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

#include "storage/lake/lake_persistent_index_parallel_compact_mgr.h"

#include <gtest/gtest.h>

#include <atomic>
#include <functional>
#include <memory>
#include <optional>
#include <thread>

#include "base/concurrency/countdown_latch.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/time/monotime.h"
#include "base/utility/defer_op.h"
#include "column/column_helper.h"
#include "column/raw_data_visitor.h"
#include "common/config_primary_key_fwd.h"
#include "common/config_starlet_fwd.h"
#include "common/thread/threadpool.h"
#include "fs/fs.h"
#include "fs/fs_util.h"
#include "fs/remote_read_context.h"
#include "storage/chunk_helper.h"
#include "storage/lake/join_path.h"
#include "storage/lake/persistent_index_sstable.h"
#include "storage/persistent_index.h"
#include "storage/sstable/block.h"
#include "storage/sstable/comparator.h"
#include "storage/sstable/format.h"
#include "storage/sstable/iterator.h"
#include "storage/sstable/options.h"
#include "storage/sstable/table_builder.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/primary_key_encoder.h"
#include "test_util.h"
#include "testutil/column_test_helper.h"

namespace starrocks::lake {

class LakePersistentIndexParallelCompactMgrTest : public TestBase {
public:
    LakePersistentIndexParallelCompactMgrTest() : TestBase(kTestDir) {
        _tablet_metadata = std::make_shared<TabletMetadata>();
        _tablet_metadata->set_id(next_id());
        _tablet_metadata->set_version(1);
        _tablet_metadata->set_enable_persistent_index(true);
        _tablet_metadata->set_persistent_index_type(PersistentIndexTypePB::CLOUD_NATIVE);
        //
        //  | column | type | KEY | NULL |
        //  +--------+------+-----+------+
        //  |   c0   |  INT | YES |  NO  |
        //  |   c1   |  INT | NO  |  NO  |
        auto schema = _tablet_metadata->mutable_schema();
        schema->set_id(next_id());
        schema->set_num_short_key_columns(1);
        schema->set_keys_type(PRIMARY_KEYS);
        schema->set_num_rows_per_row_block(65535);
        auto c0 = schema->add_column();
        {
            c0->set_unique_id(next_id());
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        auto c1 = schema->add_column();
        {
            c1->set_unique_id(next_id());
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(false);
            c1->set_is_nullable(false);
        }
    }

protected:
    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

    // Helper function to create a test sstable file
    Status create_test_sstable(const std::string& filename, int start_key, int count,
                               PersistentIndexSstablePB* sst_pb) {
        sstable::Options options;
        std::string filepath = _tablet_mgr->sst_location(_tablet_metadata->id(), filename);
        ASSIGN_OR_RETURN(auto wf, fs::new_writable_file(filepath));
        sstable::TableBuilder builder(options, wf.get());

        std::string first_key;
        std::string last_key;
        for (int i = 0; i < count; i++) {
            std::string key = fmt::format("key_{:016X}", start_key + i);
            if (i == 0) first_key = key;
            if (i == count - 1) last_key = key;
            IndexValue val(start_key + i);
            IndexValuesWithVerPB val_pb;
            auto* v = val_pb.add_values();
            v->set_version(1);
            v->set_rssid(val.get_rssid());
            v->set_rowid(val.get_rowid());
            builder.Add(Slice(key), val_pb.SerializeAsString());
        }
        RETURN_IF_ERROR(builder.Finish());
        uint64_t filesize = builder.FileSize();
        RETURN_IF_ERROR(wf->close());

        // Fill the sstable pb
        sst_pb->set_filename(filename);
        sst_pb->set_filesize(filesize);
        if (count > 0) {
            sst_pb->mutable_range()->set_start_key(builder.KeyRange().first.to_string());
            sst_pb->mutable_range()->set_end_key(builder.KeyRange().second.to_string());
        }
        auto fileset_id = UniqueId::gen_uid();
        sst_pb->mutable_fileset_id()->CopyFrom(fileset_id.to_proto());

        return Status::OK();
    }

    Status create_test_sstable_with_rssid(const std::string& filename, int start_key, int count, uint32_t rssid_base,
                                          PersistentIndexSstablePB* sst_pb) {
        sstable::Options options;
        std::string filepath = _tablet_mgr->sst_location(_tablet_metadata->id(), filename);
        ASSIGN_OR_RETURN(auto wf, fs::new_writable_file(filepath));
        sstable::TableBuilder builder(options, wf.get());

        for (int i = 0; i < count; i++) {
            std::string key = fmt::format("key_{:016X}", start_key + i);
            IndexValuesWithVerPB val_pb;
            auto* v = val_pb.add_values();
            v->set_version(1);
            v->set_rssid(rssid_base + i);
            v->set_rowid(i);
            builder.Add(Slice(key), val_pb.SerializeAsString());
        }
        RETURN_IF_ERROR(builder.Finish());
        uint64_t filesize = builder.FileSize();
        RETURN_IF_ERROR(wf->close());

        sst_pb->set_filename(filename);
        sst_pb->set_filesize(filesize);
        if (count > 0) {
            sst_pb->mutable_range()->set_start_key(builder.KeyRange().first.to_string());
            sst_pb->mutable_range()->set_end_key(builder.KeyRange().second.to_string());
        }
        auto fileset_id = UniqueId::gen_uid();
        sst_pb->mutable_fileset_id()->CopyFrom(fileset_id.to_proto());

        return Status::OK();
    }

    // Helper function to create a test sstable file using PrimaryKeyEncoder
    Status create_test_sstable_with_pk(const std::string& filename, int start_key, int count,
                                       PersistentIndexSstablePB* sst_pb, bool shared = false) {
        sstable::Options options;
        std::string filepath = _tablet_mgr->sst_location(_tablet_metadata->id(), filename);
        ASSIGN_OR_RETURN(auto wf, fs::new_writable_file(filepath));
        sstable::TableBuilder builder(options, wf.get());

        std::vector<ColumnId> pk_columns = {0};
        auto pkey_schema = ChunkHelper::convert_schema(TabletSchema::create(_tablet_metadata->schema()), pk_columns);

        for (int i = 0; i < count; i++) {
            auto chunk = std::make_unique<Chunk>();
            auto col = ColumnHelper::create_column(TYPE_INT_DESC, false);
            col->append_datum(Datum((int32_t)(start_key + i)));
            chunk->append_column(std::move(col), (SlotId)0);

            MutableColumnPtr pk_column;
            const auto encoding_type = _tablet_metadata->has_range() ? PrimaryKeyEncodingType::PK_ENCODING_TYPE_V2
                                                                     : PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1;
            RETURN_IF_ERROR(PrimaryKeyEncoder::create_column(pkey_schema, &pk_column, encoding_type));
            PrimaryKeyEncoder::encode(pkey_schema, *chunk, 0, 1, pk_column.get(), encoding_type);
            std::string key;
            if (pk_column->is_binary()) {
                key = ColumnHelper::get_binary_column(pk_column.get())->get_slice(0).to_string();
            } else {
                RawDataVisitor visitor;
                EXPECT_OK(pk_column->accept(&visitor));
                key = std::string(reinterpret_cast<const char*>(visitor.result()), pk_column->type_size());
            }

            IndexValue val(start_key + i);
            IndexValuesWithVerPB val_pb;
            auto* v = val_pb.add_values();
            v->set_version(1);
            v->set_rssid(val.get_rssid());
            v->set_rowid(val.get_rowid());
            builder.Add(Slice(key), val_pb.SerializeAsString());
        }
        RETURN_IF_ERROR(builder.Finish());
        uint64_t filesize = builder.FileSize();
        RETURN_IF_ERROR(wf->close());

        // Fill the sstable pb
        sst_pb->set_filename(filename);
        sst_pb->set_filesize(filesize);
        if (count > 0) {
            sst_pb->mutable_range()->set_start_key(builder.KeyRange().first.to_string());
            sst_pb->mutable_range()->set_end_key(builder.KeyRange().second.to_string());
        }
        auto fileset_id = UniqueId::gen_uid();
        sst_pb->mutable_fileset_id()->CopyFrom(fileset_id.to_proto());
        sst_pb->set_shared(shared);

        return Status::OK();
    }

    StatusOr<std::unique_ptr<PersistentIndexSstable>> open_sstable(const PersistentIndexSstablePB& sst_pb) {
        RandomAccessFileOptions opts;
        std::string filepath = _tablet_mgr->sst_location(_tablet_metadata->id(), sst_pb.filename());
        ASSIGN_OR_RETURN(auto rf, fs::new_random_access_file(opts, filepath));
        auto sst = std::make_unique<PersistentIndexSstable>();
        RETURN_IF_ERROR(sst->init(std::move(rf), sst_pb, nullptr, false));
        return sst;
    }

    // Gives the tablet the key range [lower, upper) on c0; a missing bound leaves that side unbounded.
    void set_tablet_range(std::optional<int32_t> lower, std::optional<int32_t> upper) {
        _tablet_metadata->mutable_schema()->set_primary_key_encoding_type(PK_ENCODING_TYPE_V2);
        auto* range = _tablet_metadata->mutable_range();
        if (lower.has_value()) {
            auto* value = range->mutable_lower_bound()->add_values();
            value->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
            value->set_value(std::to_string(*lower));
            range->set_lower_bound_included(true);
        }
        if (upper.has_value()) {
            auto* value = range->mutable_upper_bound()->add_values();
            value->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
            value->set_value(std::to_string(*upper));
            range->set_upper_bound_included(false);
        }
    }

    // The index key of c0 = v under the order-preserving encoding of a range-distribution tablet.
    std::string encode_int_key(int32_t v) {
        auto pk_columns = std::vector<ColumnId>{0};
        auto pkey_schema = ChunkHelper::convert_schema(TabletSchema::create(_tablet_metadata->schema()), pk_columns);
        auto chunk = std::make_unique<Chunk>();
        auto col = ColumnTestHelper::build_column<int32_t>({v});
        chunk->append_column(std::move(col), (SlotId)0);
        MutableColumnPtr pk_column;
        EXPECT_OK(
                PrimaryKeyEncoder::create_column(pkey_schema, &pk_column, PrimaryKeyEncodingType::PK_ENCODING_TYPE_V2));
        PrimaryKeyEncoder::encode(pkey_schema, *chunk, 0, 1, pk_column.get(),
                                  PrimaryKeyEncodingType::PK_ENCODING_TYPE_V2);
        if (pk_column->is_binary()) {
            return ColumnHelper::get_binary_column(pk_column.get())->get_slice(0).to_string();
        } else {
            RawDataVisitor visitor;
            EXPECT_OK(pk_column->accept(&visitor));
            return std::string(reinterpret_cast<const char*>(visitor.result()), pk_column->type_size());
        }
    }

    // Compacts `sst` as the only input and expects one private output under a new file name whose keys run from
    // `first` to `last`.
    void expect_lone_sstable_rewritten(const PersistentIndexSstablePB& sst, int32_t first, int32_t last) {
        auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
        ASSERT_OK(mgr->init());
        std::vector<std::vector<PersistentIndexSstablePB>> candidates;
        candidates.push_back({sst});

        std::vector<PersistentIndexSstablePB> output_sstables;
        ASSERT_OK(mgr->compact(candidates, _tablet_metadata, true, &output_sstables));

        ASSERT_EQ(1, output_sstables.size());
        EXPECT_NE(sst.filename(), output_sstables[0].filename());
        EXPECT_FALSE(output_sstables[0].shared());
        ASSERT_TRUE(output_sstables[0].has_range());
        EXPECT_EQ(encode_int_key(first), output_sstables[0].range().start_key());
        EXPECT_EQ(encode_int_key(last), output_sstables[0].range().end_key());
    }

    constexpr static const char* const kTestDir = "test_lake_persistent_index_parallel_compact_mgr";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
};

// ============================================================================
// Tests for key_ranges_overlap static method
// ============================================================================

class KeyRangesOverlapTest : public ::testing::Test {};

TEST_F(KeyRangesOverlapTest, test_non_overlapping_left_before_right) {
    // [000, 100] and [200, 300] - no overlap
    std::string start1 = "000";
    std::string end1 = "100";
    std::string start2 = "200";
    std::string end2 = "300";

    bool overlap = LakePersistentIndexParallelCompactMgr::key_ranges_overlap(start1, end1, start2, end2);
    ASSERT_FALSE(overlap);
}

TEST_F(KeyRangesOverlapTest, test_non_overlapping_right_before_left) {
    // [200, 300] and [000, 100] - no overlap
    std::string start1 = "200";
    std::string end1 = "300";
    std::string start2 = "000";
    std::string end2 = "100";

    bool overlap = LakePersistentIndexParallelCompactMgr::key_ranges_overlap(start1, end1, start2, end2);
    ASSERT_FALSE(overlap);
}

TEST_F(KeyRangesOverlapTest, test_adjacent_ranges_with_overlap) {
    // [000, 100] and [100, 200] - overlap at point 100 (end is inclusive)
    std::string start1 = "000";
    std::string end1 = "100";
    std::string start2 = "100";
    std::string end2 = "200";

    bool overlap = LakePersistentIndexParallelCompactMgr::key_ranges_overlap(start1, end1, start2, end2);
    ASSERT_TRUE(overlap);
}

TEST_F(KeyRangesOverlapTest, test_adjacent_ranges_no_overlap) {
    // [000, 099] and [100, 200] - no overlap (truly adjacent)
    std::string start1 = "000";
    std::string end1 = "099";
    std::string start2 = "100";
    std::string end2 = "200";

    bool overlap = LakePersistentIndexParallelCompactMgr::key_ranges_overlap(start1, end1, start2, end2);
    ASSERT_FALSE(overlap);
}

TEST_F(KeyRangesOverlapTest, test_partial_overlap_left_extends_into_right) {
    // [000, 150] and [100, 200] - overlaps in [100, 150]
    std::string start1 = "000";
    std::string end1 = "150";
    std::string start2 = "100";
    std::string end2 = "200";

    bool overlap = LakePersistentIndexParallelCompactMgr::key_ranges_overlap(start1, end1, start2, end2);
    ASSERT_TRUE(overlap);
}

TEST_F(KeyRangesOverlapTest, test_partial_overlap_right_extends_into_left) {
    // [100, 200] and [000, 150] - overlaps in [100, 150]
    std::string start1 = "100";
    std::string end1 = "200";
    std::string start2 = "000";
    std::string end2 = "150";

    bool overlap = LakePersistentIndexParallelCompactMgr::key_ranges_overlap(start1, end1, start2, end2);
    ASSERT_TRUE(overlap);
}

TEST_F(KeyRangesOverlapTest, test_complete_overlap_same_ranges) {
    // [100, 200] and [100, 200] - completely overlap
    std::string start1 = "100";
    std::string end1 = "200";
    std::string start2 = "100";
    std::string end2 = "200";

    bool overlap = LakePersistentIndexParallelCompactMgr::key_ranges_overlap(start1, end1, start2, end2);
    ASSERT_TRUE(overlap);
}

TEST_F(KeyRangesOverlapTest, test_containment_left_contains_right) {
    // [000, 300] contains [100, 200]
    std::string start1 = "000";
    std::string end1 = "300";
    std::string start2 = "100";
    std::string end2 = "200";

    bool overlap = LakePersistentIndexParallelCompactMgr::key_ranges_overlap(start1, end1, start2, end2);
    ASSERT_TRUE(overlap);
}

TEST_F(KeyRangesOverlapTest, test_containment_right_contains_left) {
    // [100, 200] is contained by [000, 300]
    std::string start1 = "100";
    std::string end1 = "200";
    std::string start2 = "000";
    std::string end2 = "300";

    bool overlap = LakePersistentIndexParallelCompactMgr::key_ranges_overlap(start1, end1, start2, end2);
    ASSERT_TRUE(overlap);
}

TEST_F(KeyRangesOverlapTest, test_partial_overlap_ranges) {
    // [000, 150] and [100, 200] - partial overlap
    std::string start1 = "000";
    std::string end1 = "150";
    std::string start2 = "100";
    std::string end2 = "200";

    bool overlap = LakePersistentIndexParallelCompactMgr::key_ranges_overlap(start1, end1, start2, end2);
    ASSERT_TRUE(overlap);
}

// ============================================================================
// Tests for LakePersistentIndexParallelCompactMgr
// ============================================================================

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_init) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_init_and_shutdown) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());
    mgr->shutdown();
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_empty_candidates) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    std::vector<PersistentIndexSstablePB> output_sstables;

    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));
    ASSERT_TRUE(output_sstables.empty());
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_single_sstable) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create one sstable
    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 100, &sst1));

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1});

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));

    // Should have one output (optimization: single sstable is reused)
    ASSERT_EQ(1, output_sstables.size());
    ASSERT_EQ(sst1.filename(), output_sstables[0].filename());
    // fileset id should be updated
    ASSERT_TRUE(UniqueId(sst1.fileset_id()) != UniqueId(output_sstables[0].fileset_id()));
    // check range
    ASSERT_EQ(output_sstables[0].range().start_key(), sst1.range().start_key());
    ASSERT_EQ(output_sstables[0].range().end_key(), sst1.range().end_key());
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_multiple_non_overlapping_sstables) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create multiple non-overlapping sstables
    PersistentIndexSstablePB sst1, sst2, sst3;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 100, &sst1));
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 1000, 100, &sst2));
    ASSERT_OK(create_test_sstable("test_sst_3.sst", 2000, 100, &sst3));

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1, sst2, sst3});

    // Set threshold to force splitting into multiple tasks
    auto old_threshold = config::pk_index_parallel_compaction_task_split_threshold_bytes;
    config::pk_index_parallel_compaction_task_split_threshold_bytes = 1; // Very small threshold

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));

    ASSERT_TRUE(output_sstables.size() == 3);

    config::pk_index_parallel_compaction_task_split_threshold_bytes = old_threshold;
    // check ranges
    ASSERT_EQ(output_sstables[0].range().start_key(), sst1.range().start_key());
    ASSERT_EQ(output_sstables[0].range().end_key(), sst1.range().end_key());
    ASSERT_EQ(output_sstables[1].range().start_key(), sst2.range().start_key());
    ASSERT_EQ(output_sstables[1].range().end_key(), sst2.range().end_key());
    ASSERT_EQ(output_sstables[2].range().start_key(), sst3.range().start_key());
    ASSERT_EQ(output_sstables[2].range().end_key(), sst3.range().end_key());
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_multiple_non_overlapping_sstables2) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create multiple non-overlapping sstables
    PersistentIndexSstablePB sst1, sst2, sst3;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 100, &sst1));
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 1000, 100, &sst2));
    ASSERT_OK(create_test_sstable("test_sst_3.sst", 2000, 100, &sst3));

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1, sst2, sst3});

    // Set threshold to force splitting into multiple tasks
    auto old_threshold = config::pk_index_parallel_compaction_task_split_threshold_bytes;
    config::pk_index_parallel_compaction_task_split_threshold_bytes = 1; // Very small threshold

    std::vector<std::shared_ptr<LakePersistentIndexParallelCompactTask>> tasks;
    mgr->TEST_generate_compaction_tasks(candidates, _tablet_metadata, false, &tasks);

    ASSERT_EQ(tasks.size(), 3);

    config::pk_index_parallel_compaction_task_split_threshold_bytes = old_threshold;
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_overlapping_sstables) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create overlapping sstables (keys 0-99 and 50-149 overlap)
    PersistentIndexSstablePB sst1, sst2;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 100, &sst1));
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 50, 100, &sst2));

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1});
    candidates.push_back({sst2});

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));

    // Should successfully compact overlapping sstables
    ASSERT_TRUE(output_sstables.size() == 1);
    // check range
    ASSERT_EQ(output_sstables[0].range().start_key(), sst1.range().start_key());
    ASSERT_EQ(output_sstables[0].range().end_key(), sst2.range().end_key());
}

#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
// Overwrite the 1-byte compression-type trailer of the first data block with an
// invalid value, reproducing the production "Corruption: bad block type" failure.
// The block is located through the footer -> index block, so the injection is
// deterministic no matter whether block checksum verification is enabled (with
// checksums on, the same read fails as a checksum mismatch -- still Corruption).
static void corrupt_first_data_block_type_byte(const std::string& path) {
    ASSIGN_OR_ABORT(auto rf, fs::new_random_access_file(path));
    ASSIGN_OR_ABORT(auto file_size, rf->get_size());
    ASSERT_GT(file_size, sstable::Footer::kEncodedLength);
    std::string content(file_size, '\0');
    ASSERT_OK(rf->read_at_fully(0, content.data(), file_size));

    sstable::Footer footer;
    Slice footer_input(content.data() + file_size - sstable::Footer::kEncodedLength, sstable::Footer::kEncodedLength);
    ASSERT_OK(footer.DecodeFrom(&footer_input));
    sstable::BlockContents index_contents;
    index_contents.data = Slice(content.data() + footer.index_handle().offset(), footer.index_handle().size());
    index_contents.cachable = false;
    index_contents.heap_allocated = false;
    sstable::Block index_block(index_contents);
    std::unique_ptr<sstable::Iterator> iter(index_block.NewIterator(sstable::BytewiseComparator()));
    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    Slice handle_value = iter->value();
    sstable::BlockHandle first_block;
    ASSERT_OK(first_block.DecodeFrom(&handle_value));
    // The compression-type byte sits right after the block payload.
    size_t type_offset = first_block.offset() + first_block.size();
    ASSERT_LT(type_offset, content.size());
    content[type_offset] = 0x7f;

    WritableFileOptions wf_opts;
    wf_opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ABORT(auto wf, FileSystem::Default()->new_writable_file(wf_opts, path));
    ASSERT_OK(wf->append(Slice(content)));
    ASSERT_OK(wf->close());
}

// A corrupted data block in one input sstable must fail the whole task as Corruption
// and drop the local cache of every input sstable, so the next compaction round
// re-reads from remote storage instead of hitting the same bad blocks again.
TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_drops_corrupted_cache) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    PersistentIndexSstablePB sst1, sst2;
    ASSERT_OK(create_test_sstable("corrupted_cache_sst_1.sst", 0, 100, &sst1));
    ASSERT_OK(create_test_sstable("corrupted_cache_sst_2.sst", 50, 100, &sst2));

    // Corrupt the first data block of one input (the index block and footer near the
    // file tail stay intact so opening still succeeds).
    corrupt_first_data_block_type_byte(_tablet_mgr->sst_location(_tablet_metadata->id(), sst1.filename()));

    bool old_cfg = config::lake_clear_corrupted_cache_data;
    config::lake_clear_corrupted_cache_data = true;
    std::atomic<int> drop_cnt{0}; // the task runs on the compaction thread pool
    SyncPoint::GetInstance()->SetCallBack("PersistentIndexSstable::drop_corrupted_cache", [&](void*) { ++drop_cnt; });
    SyncPoint::GetInstance()->EnableProcessing();

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1});
    candidates.push_back({sst2});
    std::vector<PersistentIndexSstablePB> output_sstables;
    auto st = mgr->compact(candidates, _tablet_metadata, false, &output_sstables);

    SyncPoint::GetInstance()->ClearCallBack("PersistentIndexSstable::drop_corrupted_cache");
    SyncPoint::GetInstance()->DisableProcessing();
    config::lake_clear_corrupted_cache_data = old_cfg;

    ASSERT_TRUE(st.is_corruption()) << st;
    // Both input sstables of the failed task must have their local cache dropped.
    ASSERT_EQ(2, drop_cnt.load());
}
#endif // USE_STAROS && !BUILD_FORMAT_LIB

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_apply_rssid_offset) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    PersistentIndexSstablePB sst1;
    PersistentIndexSstablePB sst2;
    ASSERT_OK(create_test_sstable_with_rssid("test_sst_offset_1.sst", 0, 3, 10, &sst1));
    ASSERT_OK(create_test_sstable_with_rssid("test_sst_offset_2.sst", 0, 3, 20, &sst2));
    sst1.set_max_rss_rowid(static_cast<uint64_t>(1) << 32);
    sst2.set_max_rss_rowid(static_cast<uint64_t>(2) << 32);
    sst2.set_rssid_offset(5);

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1});
    candidates.push_back({sst2});

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));
    ASSERT_EQ(1, output_sstables.size());

    ASSIGN_OR_ABORT(auto output_sst, open_sstable(output_sstables[0]));
    std::vector<std::string> key_strs;
    std::vector<Slice> keys;
    KeyIndexSet key_indexes;
    for (int i = 0; i < 3; ++i) {
        key_strs.emplace_back(fmt::format("key_{:016X}", i));
        keys.emplace_back(key_strs.back());
        key_indexes.insert(i);
    }

    std::vector<IndexValue> values(keys.size(), IndexValue(NullIndexValue));
    KeyIndexSet found_key_indexes;
    ASSERT_OK(output_sst->multi_get(keys.data(), key_indexes, -1, values.data(), &found_key_indexes));
    ASSERT_EQ(key_indexes.size(), found_key_indexes.size());

    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(values[i].get_rssid(), 20U + static_cast<uint32_t>(i) + 5U);
        EXPECT_EQ(values[i].get_rowid(), static_cast<uint32_t>(i));
    }
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_multiple_filesets) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create sstables from multiple filesets
    PersistentIndexSstablePB sst1, sst2, sst3, sst4;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 50, &sst1));
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 100, 50, &sst2));
    ASSERT_OK(create_test_sstable("test_sst_3.sst", 25, 50, &sst3));  // Overlaps with sst1
    ASSERT_OK(create_test_sstable("test_sst_4.sst", 125, 50, &sst4)); // Overlaps with sst2

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1, sst2}); // First fileset
    candidates.push_back({sst3, sst4}); // Second fileset

    // Set threshold to force splitting into multiple tasks
    auto old_threshold = config::pk_index_parallel_compaction_task_split_threshold_bytes;
    config::pk_index_parallel_compaction_task_split_threshold_bytes = 1; // Very small threshold

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));

    config::pk_index_parallel_compaction_task_split_threshold_bytes = old_threshold;

    // Should successfully merge multiple filesets
    ASSERT_TRUE(output_sstables.size() == 4);
    // check range
    ASSERT_EQ(output_sstables[0].range().start_key(), sst1.range().start_key());
    ASSERT_EQ(output_sstables[3].range().end_key(), sst4.range().end_key());
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_with_key_dict) {
    // PRIMARY KEY(c0 BIGINT, c1 VARCHAR): the key is c0 big-endian with the sign bit flipped, then c1.
    auto* schema = _tablet_metadata->mutable_schema();
    schema->clear_column();
    schema->set_num_short_key_columns(2);
    auto add_column = [&](const std::string& name, const std::string& type, bool is_key) {
        auto* column = schema->add_column();
        column->set_unique_id(next_id());
        column->set_name(name);
        column->set_type(type);
        column->set_is_key(is_key);
        column->set_is_nullable(false);
        if (type == "VARCHAR") column->set_length(64);
    };
    add_column("c0", "BIGINT", true);
    add_column("c1", "VARCHAR", true);
    add_column("c2", "INT", false);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    auto make_key = [](int64_t id, const std::string& type) {
        uint64_t u = static_cast<uint64_t>(id) ^ (1ULL << 63);
        std::string key;
        for (int i = 7; i >= 0; --i) key.push_back(static_cast<char>((u >> (i * 8)) & 0xff));
        return key + type;
    };
    const std::vector<std::string> types = {"order_created", "order_paid", "order_shipped", "order_cancelled"};
    const sstable::KeyLayout layout = {{8}, {0}};

    // Three inputs whose keys interleave: two with dictionaries that each know half of the types, one without.
    std::vector<std::string> all_keys;
    std::vector<PersistentIndexSstablePB> inputs(3);
    for (int part = 0; part < 3; ++part) {
        auto options_ptr = std::make_shared<sstable::KeyDictOptions>();
        if (part < 2) {
            std::vector<std::string> values = {types[part * 2], types[part * 2 + 1]};
            std::sort(values.begin(), values.end());
            ASSIGN_OR_ABORT(options_ptr->dict, sstable::KeyDict::create(layout, {{1, values}}));
            options_ptr->layout = layout;
        }
        sstable::Options options;
        if (part < 2) options.key_dict_options = options_ptr;
        const std::string filename = fmt::format("test_key_dict_{}.sst", part);
        ASSIGN_OR_ABORT(auto wf, fs::new_writable_file(_tablet_mgr->sst_location(_tablet_metadata->id(), filename)));
        sstable::TableBuilder builder(options, wf.get());
        for (int64_t id = part; id < 600; id += 3) {
            const std::string key = make_key(id, types[id % 4]);
            all_keys.push_back(key);
            IndexValuesWithVerPB val_pb;
            auto* v = val_pb.add_values();
            v->set_version(1);
            v->set_rssid(0);
            v->set_rowid(static_cast<uint32_t>(id));
            ASSERT_OK(builder.Add(Slice(key), Slice(val_pb.SerializeAsString())));
        }
        ASSERT_OK(builder.Finish());
        ASSERT_OK(wf->close());
        inputs[part].set_filename(filename);
        inputs[part].set_filesize(builder.FileSize());
        inputs[part].mutable_range()->set_start_key(builder.KeyRange().first.to_string());
        inputs[part].mutable_range()->set_end_key(builder.KeyRange().second.to_string());
        inputs[part].mutable_fileset_id()->CopyFrom(UniqueId::gen_uid().to_proto());
    }
    std::sort(all_keys.begin(), all_keys.end());
    ASSIGN_OR_ABORT(auto input0, open_sstable(inputs[0]));
    ASSERT_NE(nullptr, input0->key_dict());

    auto compact = [&](bool enable, std::vector<PersistentIndexSstablePB>* outputs) {
        const bool old = config::lake_enable_pk_index_sst_dict_encoding;
        config::lake_enable_pk_index_sst_dict_encoding = enable;
        DeferOp restore([&] { config::lake_enable_pk_index_sst_dict_encoding = old; });
        auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
        ASSERT_OK(mgr->init());
        std::vector<std::vector<PersistentIndexSstablePB>> candidates = {{inputs[0]}, {inputs[1]}, {inputs[2]}};
        ASSERT_OK(mgr->compact(candidates, _tablet_metadata, true, outputs));
        ASSERT_FALSE(outputs->empty());
    };

    for (bool enable : {true, false}) {
        std::vector<PersistentIndexSstablePB> outputs;
        ASSERT_NO_FATAL_FAILURE(compact(enable, &outputs));
        ASSERT_EQ(all_keys.front(), outputs.front().range().start_key());
        ASSERT_EQ(all_keys.back(), outputs.back().range().end_key());
        std::vector<std::string> keys;
        for (const auto& output : outputs) {
            ASSIGN_OR_ABORT(auto sst, open_sstable(output));
            if (enable) {
                // The output keeps every value the inputs' dictionaries had, so all four types get codes.
                ASSERT_NE(nullptr, sst->key_dict());
                ASSERT_EQ(1, sst->key_dict()->columns().size());
                ASSERT_EQ(types.size(), sst->key_dict()->columns()[0].values.size());
            } else {
                ASSERT_EQ(nullptr, sst->key_dict());
            }
            sstable::ReadOptions read_options;
            std::unique_ptr<sstable::Iterator> iter(sst->new_iterator(read_options));
            for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
                keys.push_back(iter->key().to_string());
                IndexValuesWithVerPB val_pb;
                ASSERT_TRUE(val_pb.ParseFromArray(iter->value().data, iter->value().size));
                const std::string& key = keys.back();
                uint64_t u = 0;
                for (int i = 0; i < 8; ++i) u = (u << 8) | static_cast<uint8_t>(key[i]);
                ASSERT_EQ(static_cast<uint32_t>(u ^ (1ULL << 63)), val_pb.values(0).rowid());
            }
            ASSERT_OK(iter->status());
        }
        ASSERT_EQ(all_keys, keys) << "enable=" << enable;
    }
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_with_merge_base_level) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create test sstables
    PersistentIndexSstablePB sst1, sst2;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 50, &sst1));
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 100, 50, &sst2));

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1, sst2});

    std::vector<PersistentIndexSstablePB> output_sstables;
    // Test with merge_base_level = true
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, true, &output_sstables));

    ASSERT_EQ(output_sstables.size(), 2);
    // check ranges
    ASSERT_EQ(output_sstables[0].range().start_key(), sst1.range().start_key());
    ASSERT_EQ(output_sstables[0].range().end_key(), sst1.range().end_key());
    ASSERT_EQ(output_sstables[1].range().start_key(), sst2.range().start_key());
    ASSERT_EQ(output_sstables[1].range().end_key(), sst2.range().end_key());
    // fileset ids should be updated
    ASSERT_TRUE(UniqueId(sst1.fileset_id()) != UniqueId(output_sstables[0].fileset_id()));
    ASSERT_TRUE(UniqueId(sst2.fileset_id()) != UniqueId(output_sstables[1].fileset_id()));
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_parallel_execution) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create many non-overlapping sstables to trigger parallel execution
    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    std::vector<PersistentIndexSstablePB> fileset;

    for (int i = 0; i < 10; i++) {
        PersistentIndexSstablePB sst;
        ASSERT_OK(create_test_sstable(fmt::format("test_sst_{}.sst", i), i * 1000, 100, &sst));
        fileset.push_back(sst);
    }
    candidates.push_back(fileset);

    // Set threshold to force splitting into multiple tasks
    auto old_threshold = config::pk_index_parallel_compaction_task_split_threshold_bytes;
    config::pk_index_parallel_compaction_task_split_threshold_bytes = 1;

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));

    // Should have outputs
    ASSERT_EQ(output_sstables.size(), 10);

    // Verify outputs are sorted by start_key
    for (size_t i = 1; i < output_sstables.size(); i++) {
        ASSERT_LT(output_sstables[i - 1].range().start_key(), output_sstables[i].range().start_key());
    }

    config::pk_index_parallel_compaction_task_split_threshold_bytes = old_threshold;
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_with_threshold_control) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create sstables
    PersistentIndexSstablePB sst1, sst2, sst3;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 100, &sst1));
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 1000, 100, &sst2));
    ASSERT_OK(create_test_sstable("test_sst_3.sst", 2000, 100, &sst3));

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1});
    candidates.push_back({sst2});
    candidates.push_back({sst3});

    // Test with very large threshold - should merge into single task
    auto old_threshold = config::pk_index_parallel_compaction_task_split_threshold_bytes;
    config::pk_index_parallel_compaction_task_split_threshold_bytes = 1024 * 1024 * 1024; // 1GB

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));

    ASSERT_EQ(output_sstables.size(), 1);
    // check range
    ASSERT_EQ(output_sstables[0].range().start_key(), sst1.range().start_key());
    ASSERT_EQ(output_sstables[0].range().end_key(), sst3.range().end_key());

    config::pk_index_parallel_compaction_task_split_threshold_bytes = old_threshold;
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_with_empty_sstable) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create empty sstable (0 entries)
    PersistentIndexSstablePB sst1, sst2;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 0, &sst1)); // Empty
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 100, 50, &sst2));

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1});
    candidates.push_back({sst2});

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));

    // Should handle empty sstables gracefully
    ASSERT_EQ(output_sstables.size(), 1);
    // check range
    ASSERT_EQ(output_sstables[0].range().start_key(), sst2.range().start_key());
    ASSERT_EQ(output_sstables[0].range().end_key(), sst2.range().end_key());
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_sstable_without_range) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create sstable without range (infinite boundary)
    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 100, &sst1));
    sst1.clear_range(); // Clear the range to simulate infinite boundary

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1});

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));

    // Should create single task without parallel splitting
    ASSERT_EQ(output_sstables.size(), 1);
    // should rewrite the sstable, so that the output declares a key range
    ASSERT_NE(output_sstables[0].filename(), sst1.filename());
    ASSERT_EQ(output_sstables[0].range().start_key(), fmt::format("key_{:016X}", 0));
    ASSERT_EQ(output_sstables[0].range().end_key(), fmt::format("key_{:016X}", 99));
}

// ============================================================================
// Tests for LakePersistentIndexParallelCompactTask
// ============================================================================

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_task_run_with_empty_input) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());
    std::vector<std::vector<PersistentIndexSstablePB>> input_sstables;
    auto fileset_id = UniqueId::gen_uid();
    SstSeekRange seek_range{"", ""}; // Empty range means full range

    auto task = std::make_shared<LakePersistentIndexParallelCompactTask>(
            input_sstables, _tablet_mgr.get(), _tablet_metadata, false, fileset_id, seek_range);

    auto cb = std::make_unique<AsyncCompactCB>(
            mgr->thread_pool()->new_token(ThreadPool::ExecutionMode::CONCURRENT),
            [](const std::vector<PersistentIndexSstablePB>& sstables) { return Status::OK(); });
    task->set_cb(cb.get());
    // Empty input should return error
    ASSERT_OK(cb->thread_pool_token()->submit(task));
    auto st = cb->wait_for();
    ASSERT_FALSE(st.ok());
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_task_run_with_null_tablet_mgr) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 100, &sst1));

    std::vector<std::vector<PersistentIndexSstablePB>> input_sstables;
    input_sstables.push_back({sst1});
    auto fileset_id = UniqueId::gen_uid();
    SstSeekRange seek_range{"", ""}; // Empty range means full range

    auto task = std::make_shared<LakePersistentIndexParallelCompactTask>(input_sstables, nullptr, _tablet_metadata,
                                                                         false, fileset_id, seek_range);

    auto cb = std::make_unique<AsyncCompactCB>(
            mgr->thread_pool()->new_token(ThreadPool::ExecutionMode::CONCURRENT),
            [](const std::vector<PersistentIndexSstablePB>& sstables) { return Status::OK(); });
    task->set_cb(cb.get());
    // Null tablet_mgr should return error
    ASSERT_OK(cb->thread_pool_token()->submit(task));
    auto st = cb->wait_for();
    ASSERT_FALSE(st.ok());
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_task_run_single_sstable_optimization) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 100, &sst1));

    std::vector<std::vector<PersistentIndexSstablePB>> input_sstables;
    input_sstables.push_back({sst1});
    auto fileset_id = UniqueId::gen_uid();
    SstSeekRange seek_range{"", ""}; // Empty range means full range

    auto task = std::make_shared<LakePersistentIndexParallelCompactTask>(
            input_sstables, _tablet_mgr.get(), _tablet_metadata, false, fileset_id, seek_range);

    std::vector<PersistentIndexSstablePB> output;
    auto cb = std::make_unique<AsyncCompactCB>(mgr->thread_pool()->new_token(ThreadPool::ExecutionMode::CONCURRENT),
                                               [&](const std::vector<PersistentIndexSstablePB>& sstables) {
                                                   output = sstables;
                                                   return Status::OK();
                                               });
    task->set_cb(cb.get());
    ASSERT_OK(cb->thread_pool_token()->submit(task));

    // Single sstable should be reused without merge
    ASSERT_OK(cb->wait_for());
    ASSERT_EQ(1, output.size());
    ASSERT_EQ(sst1.filename(), output[0].filename());
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_task_run_multiple_sstables) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    PersistentIndexSstablePB sst1, sst2;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 50, &sst1));
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 100, 50, &sst2));

    std::vector<std::vector<PersistentIndexSstablePB>> input_sstables;
    input_sstables.push_back({sst1, sst2});
    auto fileset_id = UniqueId::gen_uid();
    SstSeekRange seek_range{"", ""}; // Empty range means full range

    std::vector<PersistentIndexSstablePB> output;
    auto task = std::make_shared<LakePersistentIndexParallelCompactTask>(
            input_sstables, _tablet_mgr.get(), _tablet_metadata, false, fileset_id, seek_range);
    auto cb = std::make_unique<AsyncCompactCB>(mgr->thread_pool()->new_token(ThreadPool::ExecutionMode::CONCURRENT),
                                               [&](const std::vector<PersistentIndexSstablePB>& sstables) {
                                                   output = sstables;
                                                   return Status::OK();
                                               });
    task->set_cb(cb.get());
    ASSERT_OK(cb->thread_pool_token()->submit(task));

    ASSERT_OK(cb->wait_for());
    // Should successfully merge multiple sstables
    ASSERT_GE(output.size(), 1);

    // Verify output fileset_id matches
    for (const auto& sst : output) {
        ASSERT_TRUE(sst.has_fileset_id());
        ASSERT_EQ(fileset_id.to_string(), UniqueId(sst.fileset_id()).to_string());
    }
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_task_run_with_overlapping_data) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());
    PersistentIndexSstablePB sst1, sst2;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 100, &sst1));
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 50, 100, &sst2)); // Overlaps with sst1

    std::vector<std::vector<PersistentIndexSstablePB>> input_sstables;
    input_sstables.push_back({sst1, sst2});
    auto fileset_id = UniqueId::gen_uid();
    SstSeekRange seek_range{"", ""}; // Empty range means full range

    std::vector<PersistentIndexSstablePB> output;
    auto task = std::make_shared<LakePersistentIndexParallelCompactTask>(
            input_sstables, _tablet_mgr.get(), _tablet_metadata, false, fileset_id, seek_range);
    auto cb = std::make_unique<AsyncCompactCB>(mgr->thread_pool()->new_token(ThreadPool::ExecutionMode::CONCURRENT),
                                               [&](const std::vector<PersistentIndexSstablePB>& sstables) {
                                                   output = sstables;
                                                   return Status::OK();
                                               });
    task->set_cb(cb.get());
    ASSERT_OK(cb->thread_pool_token()->submit(task));
    ASSERT_OK(cb->wait_for());

    ASSERT_GE(output.size(), 1);
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_task_run_with_merge_base_level) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());
    PersistentIndexSstablePB sst1, sst2;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 50, &sst1));
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 100, 50, &sst2));

    std::vector<std::vector<PersistentIndexSstablePB>> input_sstables;
    input_sstables.push_back({sst1, sst2});
    auto fileset_id = UniqueId::gen_uid();
    SstSeekRange seek_range{"", ""}; // Empty range means full range

    // Test with merge_base_level = true
    std::vector<PersistentIndexSstablePB> output;
    auto task = std::make_shared<LakePersistentIndexParallelCompactTask>(
            input_sstables, _tablet_mgr.get(), _tablet_metadata, true, fileset_id, seek_range);
    auto cb = std::make_unique<AsyncCompactCB>(mgr->thread_pool()->new_token(ThreadPool::ExecutionMode::CONCURRENT),
                                               [&](const std::vector<PersistentIndexSstablePB>& sstables) {
                                                   output = sstables;
                                                   return Status::OK();
                                               });
    task->set_cb(cb.get());
    ASSERT_OK(cb->thread_pool_token()->submit(task));
    ASSERT_OK(cb->wait_for());

    ASSERT_GE(output.size(), 1);
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_task_run_multiple_filesets) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());
    PersistentIndexSstablePB sst1, sst2, sst3, sst4;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 25, &sst1));
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 50, 25, &sst2));
    ASSERT_OK(create_test_sstable("test_sst_3.sst", 0, 30, &sst3));
    ASSERT_OK(create_test_sstable("test_sst_4.sst", 50, 30, &sst4));

    std::vector<std::vector<PersistentIndexSstablePB>> input_sstables;
    input_sstables.push_back({sst1, sst2}); // Fileset 1
    input_sstables.push_back({sst3, sst4}); // Fileset 2
    auto fileset_id = UniqueId::gen_uid();
    SstSeekRange seek_range{"", ""}; // Empty range means full range

    std::vector<PersistentIndexSstablePB> output;
    auto task = std::make_shared<LakePersistentIndexParallelCompactTask>(
            input_sstables, _tablet_mgr.get(), _tablet_metadata, false, fileset_id, seek_range);
    auto cb = std::make_unique<AsyncCompactCB>(mgr->thread_pool()->new_token(ThreadPool::ExecutionMode::CONCURRENT),
                                               [&](const std::vector<PersistentIndexSstablePB>& sstables) {
                                                   output = sstables;
                                                   return Status::OK();
                                               });
    task->set_cb(cb.get());
    ASSERT_OK(cb->thread_pool_token()->submit(task));
    ASSERT_OK(cb->wait_for());

    ASSERT_EQ(output.size(), 1);
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_task_run_with_zero_size_sstable) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());
    PersistentIndexSstablePB sst1, sst2;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 0, &sst1)); // Empty sstable
    sst1.set_filesize(0);                                          // Explicitly set to 0
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 100, 50, &sst2));

    std::vector<std::vector<PersistentIndexSstablePB>> input_sstables;
    input_sstables.push_back({sst1, sst2});
    auto fileset_id = UniqueId::gen_uid();
    SstSeekRange seek_range{"", ""}; // Empty range means full range

    std::vector<PersistentIndexSstablePB> output;
    auto task = std::make_shared<LakePersistentIndexParallelCompactTask>(
            input_sstables, _tablet_mgr.get(), _tablet_metadata, false, fileset_id, seek_range);
    auto cb = std::make_unique<AsyncCompactCB>(mgr->thread_pool()->new_token(ThreadPool::ExecutionMode::CONCURRENT),
                                               [&](const std::vector<PersistentIndexSstablePB>& sstables) {
                                                   output = sstables;
                                                   return Status::OK();
                                               });
    task->set_cb(cb.get());
    ASSERT_OK(cb->thread_pool_token()->submit(task));
    ASSERT_OK(cb->wait_for());

    // Should skip zero-size sstables
    ASSERT_TRUE(output.size() > 0);
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_output_sstables_have_valid_ranges) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    PersistentIndexSstablePB sst1, sst2, sst3;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 50, &sst1));
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 100, 50, &sst2));
    ASSERT_OK(create_test_sstable("test_sst_3.sst", 200, 50, &sst3));

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1, sst2, sst3});

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));

    // Verify all outputs have valid ranges
    for (const auto& sst : output_sstables) {
        ASSERT_TRUE(sst.has_range());
        ASSERT_FALSE(sst.range().start_key().empty());
        ASSERT_FALSE(sst.range().end_key().empty());
        // start_key should be <= end_key
        ASSERT_LE(sst.range().start_key(), sst.range().end_key());
    }
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_concurrent_compaction_tasks) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create many sstables to trigger parallel tasks
    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    std::vector<PersistentIndexSstablePB> fileset;

    for (int i = 0; i < 20; i++) {
        PersistentIndexSstablePB sst;
        // Create non-overlapping ranges
        ASSERT_OK(create_test_sstable(fmt::format("test_sst_{}.sst", i), i * 500, 50, &sst));
        fileset.push_back(sst);
    }
    candidates.push_back(fileset);

    // Force small threshold to create multiple tasks
    auto old_threshold = config::pk_index_parallel_compaction_task_split_threshold_bytes;
    config::pk_index_parallel_compaction_task_split_threshold_bytes = 1;

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));

    // Should have multiple outputs
    ASSERT_EQ(output_sstables.size(), 20);

    // Verify outputs are sorted and non-overlapping
    for (size_t i = 1; i < output_sstables.size(); i++) {
        ASSERT_LE(output_sstables[i - 1].range().end_key(), output_sstables[i].range().start_key());
    }

    config::pk_index_parallel_compaction_task_split_threshold_bytes = old_threshold;
}

// ============================================================================
// Tests for AsyncCompactCB
// ============================================================================

// A real compaction task that records how it reported into its AsyncCompactCB: whether it ran or was cancelled, and
// whether the AsyncCompactCB had already destroyed its members at that point. Its input is empty, because a task
// reports into its AsyncCompactCB whatever its input.
class RecordingCompactTask : public LakePersistentIndexParallelCompactTask {
public:
    RecordingCompactTask(TabletManager* tablet_mgr, TabletMetadataPtr metadata,
                         const std::atomic<bool>* cb_members_destroyed, std::function<void()> before_run)
            : LakePersistentIndexParallelCompactTask({}, tablet_mgr, std::move(metadata), false, UniqueId::gen_uid(),
                                                     SstSeekRange()),
              _cb_members_destroyed(cb_members_destroyed),
              _before_run(std::move(before_run)) {}

    void run() override {
        if (_before_run) {
            _before_run();
        }
        _ran = true;
        _reported_into_destroyed_cb = _cb_members_destroyed->load();
        LakePersistentIndexParallelCompactTask::run();
    }

    void cancel() override {
        _cancelled = true;
        _reported_into_destroyed_cb = _cb_members_destroyed->load();
        LakePersistentIndexParallelCompactTask::cancel();
    }

    bool ran() const { return _ran; }
    bool cancelled() const { return _cancelled; }
    bool reported_into_destroyed_cb() const { return _reported_into_destroyed_cb; }

private:
    const std::atomic<bool>* _cb_members_destroyed;
    std::function<void()> _before_run;
    std::atomic<bool> _ran{false};
    std::atomic<bool> _cancelled{false};
    std::atomic<bool> _reported_into_destroyed_cb{false};
};

// A publish that fails after starting an early sst compaction destroys the AsyncCompactCB while its tasks are still
// queued or running. The tasks report into the AsyncCompactCB, so destroying it must cancel the queued task and wait
// for the running one while its members are still alive.
TEST_F(LakePersistentIndexParallelCompactMgrTest, test_destroy_cb_with_tasks_in_flight) {
    // One worker, so the second task stays queued while the first one runs.
    std::unique_ptr<ThreadPool> pool;
    ASSERT_OK(ThreadPoolBuilder("destroy_cb_test").set_min_threads(1).set_max_threads(1).build(&pool));

    std::atomic<bool> cb_members_destroyed{false};
    CountDownLatch running(1);
    CountDownLatch destroying(1);
    std::atomic<bool> hold_timed_out{false};

    // The AsyncCompactCB destroys its callback after the members its tasks report into, so the callback holds an
    // object that sets the flag when destroyed.
    auto set_flag_when_destroyed =
            std::make_shared<DeferOp<std::function<void()>>>([&]() { cb_members_destroyed = true; });
    auto cb = std::make_unique<AsyncCompactCB>(
            pool->new_token(ThreadPool::ExecutionMode::CONCURRENT),
            [set_flag_when_destroyed](const std::vector<PersistentIndexSstablePB>&) { return Status::OK(); });
    set_flag_when_destroyed.reset();
    // Releases the running task if an assertion below returns early, so that destroying the AsyncCompactCB does not
    // wait for it forever.
    DeferOp release_running_task([&]() { destroying.count_down(); });

    auto running_task =
            std::make_shared<RecordingCompactTask>(_tablet_mgr.get(), _tablet_metadata, &cb_members_destroyed, [&]() {
                running.count_down();
                destroying.wait();
                // Hold the only worker until the AsyncCompactCB destructor has done all it does before waiting for
                // this task: without the fix it has destroyed the members; with it, it has shut the token down, which
                // takes the queued task off the queue.
                const MonoTime deadline = MonoTime::Now() + MonoDelta::FromSeconds(30);
                while (!cb_members_destroyed && pool->num_queued_tasks() > 0) {
                    if (MonoTime::Now() > deadline) {
                        hold_timed_out = true;
                        break;
                    }
                    SleepFor(MonoDelta::FromMilliseconds(1));
                }
            });
    auto queued_task =
            std::make_shared<RecordingCompactTask>(_tablet_mgr.get(), _tablet_metadata, &cb_members_destroyed, nullptr);
    running_task->set_cb(cb.get());
    queued_task->set_cb(cb.get());
    ASSERT_OK(cb->thread_pool_token()->submit(running_task));
    ASSERT_TRUE(running.wait_for(MonoDelta::FromSeconds(30)));
    ASSERT_OK(cb->thread_pool_token()->submit(queued_task));
    ASSERT_EQ(1, pool->num_queued_tasks());

    destroying.count_down();
    cb.reset();

    ASSERT_TRUE(cb_members_destroyed);
    ASSERT_FALSE(hold_timed_out);
    ASSERT_TRUE(running_task->ran());
    ASSERT_FALSE(running_task->reported_into_destroyed_cb());
    ASSERT_TRUE(queued_task->cancelled());
    ASSERT_FALSE(queued_task->ran());
    ASSERT_FALSE(queued_task->reported_into_destroyed_cb());
}

// A compaction task with hooks that run before it runs or is cancelled.
class HookedCompactTask : public LakePersistentIndexParallelCompactTask {
public:
    HookedCompactTask(const std::vector<std::vector<PersistentIndexSstablePB>>& input_sstables,
                      TabletManager* tablet_mgr, TabletMetadataPtr metadata, std::function<void()> before_run,
                      std::function<void()> before_cancel)
            : LakePersistentIndexParallelCompactTask(input_sstables, tablet_mgr, std::move(metadata), false,
                                                     UniqueId::gen_uid(), SstSeekRange()),
              _before_run(std::move(before_run)),
              _before_cancel(std::move(before_cancel)) {}

    void run() override {
        if (_before_run) {
            _before_run();
        }
        _ran = true;
        LakePersistentIndexParallelCompactTask::run();
    }

    void cancel() override {
        if (_before_cancel) {
            _before_cancel();
        }
        _cancelled = true;
        LakePersistentIndexParallelCompactTask::cancel();
    }

    bool ran() const { return _ran; }
    bool cancelled() const { return _cancelled; }

private:
    std::function<void()> _before_run;
    std::function<void()> _before_cancel;
    std::atomic<bool> _ran{false};
    std::atomic<bool> _cancelled{false};
};

// ThreadPool::shutdown() takes the queued tasks off the token, wakes the token's waiter and only cancels those tasks
// after its workers exit. wait_for() must not apply the result of a compaction whose tasks were dropped that way,
// even before their cancellation has reported in.
TEST_F(LakePersistentIndexParallelCompactMgrTest, test_wait_for_fails_when_pool_shutdown_drops_tasks) {
    // One worker, so the second task stays queued while the first one runs.
    std::unique_ptr<ThreadPool> pool;
    ASSERT_OK(ThreadPoolBuilder("drop_tasks_test").set_min_threads(1).set_max_threads(1).build(&pool));

    PersistentIndexSstablePB sst1, sst2;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 100, &sst1));
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 1000, 100, &sst2));

    CountDownLatch running(1);
    CountDownLatch release_running(1);
    CountDownLatch waited(1);
    std::atomic<bool> result_applied{false};
    auto cb = std::make_unique<AsyncCompactCB>(pool->new_token(ThreadPool::ExecutionMode::CONCURRENT),
                                               [&](const std::vector<PersistentIndexSstablePB>&) {
                                                   result_applied = true;
                                                   return Status::OK();
                                               });
    // Releases the hooks if an assertion below returns early.
    DeferOp release_hooks([&]() {
        release_running.count_down();
        waited.count_down();
    });

    auto running_task = std::make_shared<HookedCompactTask>(
            std::vector<std::vector<PersistentIndexSstablePB>>{{sst1}}, _tablet_mgr.get(), _tablet_metadata,
            [&]() {
                running.count_down();
                release_running.wait();
            },
            nullptr);
    // Its cancellation waits until wait_for() has returned, so wait_for() sees the dropped task before it is
    // cancelled.
    auto queued_task = std::make_shared<HookedCompactTask>(
            std::vector<std::vector<PersistentIndexSstablePB>>{{sst2}}, _tablet_mgr.get(), _tablet_metadata, nullptr,
            [&]() { (void)waited.wait_for(MonoDelta::FromSeconds(30)); });
    ASSERT_OK(cb->submit(running_task));
    ASSERT_TRUE(running.wait_for(MonoDelta::FromSeconds(30)));
    ASSERT_OK(cb->submit(queued_task));

    // shutdown() waits for the running task, so it runs on its own thread.
    std::thread shutdown_thread([&pool]() { pool->shutdown(); });
    // The pool status flips in the same critical section that takes the queued task off the token.
    while (pool->is_pool_status_ok()) {
        SleepFor(MonoDelta::FromMilliseconds(1));
    }
    release_running.count_down();

    auto st = cb->wait_for();
    waited.count_down();
    shutdown_thread.join();

    ASSERT_TRUE(st.status().is_aborted()) << st.status();
    ASSERT_NE(std::string::npos, st.status().to_string().find("1 of 2 parallel compaction tasks did not run"))
            << st.status();
    ASSERT_FALSE(result_applied);
    ASSERT_TRUE(running_task->ran());
    ASSERT_FALSE(queued_task->ran());
    ASSERT_TRUE(queued_task->cancelled());
    // The cancellation has reported in, so destroying the AsyncCompactCB does not wait.
    cb.reset();
}

// Lake compaction tasks and publishes can still compact a PK index after the manager is shut down at process stop.
// They must fail rather than use a destroyed pool.
TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_after_shutdown_fails) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    PersistentIndexSstablePB sst1, sst2;
    ASSERT_OK(create_test_sstable("test_sst_1.sst", 0, 100, &sst1));
    ASSERT_OK(create_test_sstable("test_sst_2.sst", 1000, 100, &sst2));
    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1, sst2});

    mgr->shutdown();
    ASSERT_NE(nullptr, mgr->thread_pool());

    std::vector<PersistentIndexSstablePB> output_sstables;
    auto st = mgr->compact(candidates, _tablet_metadata, false, &output_sstables);
    ASSERT_TRUE(st.is_service_unavailable()) << st;
    ASSERT_TRUE(output_sstables.empty());
}

// ============================================================================
// Tests for sample_keys_from_sstable
// ============================================================================

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_sample_keys_from_small_sstable) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create a small sstable (should be less than pk_index_sstable_sample_interval_bytes)
    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable("test_sample_small.sst", 0, 100, &sst1));

    // Verify the sstable size is small
    ASSERT_LE(sst1.filesize(), config::pk_index_sstable_sample_interval_bytes);

    std::vector<std::string> sample_keys;
    ASSERT_OK(mgr->TEST_sample_keys_from_sstable(sst1, _tablet_metadata, &sample_keys));

    // For small sstables, should return only the start key
    ASSERT_EQ(sample_keys.size(), 1);
    ASSERT_EQ(sample_keys[0], sst1.range().start_key());
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_sample_keys_from_large_sstable) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Adjust the threshold to make a smaller sstable qualify as "large"
    auto old_interval = config::pk_index_sstable_sample_interval_bytes;
    config::pk_index_sstable_sample_interval_bytes = 10; // 10B
    const sstable::Comparator* comparator = sstable::BytewiseComparator();

    // Create a sstable that exceeds the reduced threshold
    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable("test_sample_large.sst", 0, 1000, &sst1));

    // Verify the sstable size is large relative to the adjusted threshold
    ASSERT_GT(sst1.filesize(), config::pk_index_sstable_sample_interval_bytes);

    std::vector<std::string> sample_keys;
    ASSERT_OK(mgr->TEST_sample_keys_from_sstable(sst1, _tablet_metadata, &sample_keys));

    // For large sstables, should return multiple sample keys based on the sampling interval.
    // The first key is always the start_key, followed by sampled keys from the index block.
    ASSERT_GT(sample_keys.size(), 1);

    // The first sample key must be the start_key (this is the core of the bug fix)
    ASSERT_EQ(sample_keys[0], sst1.range().start_key());

    // Verify sample keys are sorted
    for (size_t i = 1; i < sample_keys.size(); i++) {
        ASSERT_TRUE(comparator->Compare(sample_keys[i - 1], sample_keys[i]) < 0);
    }

    // Verify the remaining sample keys are within the sstable range
    ASSERT_TRUE(comparator->Compare(sample_keys[sample_keys.size() - 1], sst1.range().end_key()) < 0);

    // Restore original config
    config::pk_index_sstable_sample_interval_bytes = old_interval;
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_sample_keys_from_empty_sstable) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create an empty sstable
    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable("test_sample_empty.sst", 0, 0, &sst1));

    std::vector<std::string> sample_keys;
    // Empty sstable has no range, so it should handle this case
    if (sst1.has_range() && !sst1.range().start_key().empty()) {
        ASSERT_OK(mgr->TEST_sample_keys_from_sstable(sst1, _tablet_metadata, &sample_keys));
        ASSERT_EQ(sample_keys.size(), 1);
    }
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_sample_keys_boundary_case) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Adjust the threshold to a small value for testing
    auto old_interval = config::pk_index_sstable_sample_interval_bytes;
    config::pk_index_sstable_sample_interval_bytes = 5000; // 5KB

    // Create an sstable with size close to the threshold
    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable("test_sample_boundary.sst", 0, 100, &sst1));

    std::vector<std::string> sample_keys;
    ASSERT_OK(mgr->TEST_sample_keys_from_sstable(sst1, _tablet_metadata, &sample_keys));

    // Should return at least one sample key
    ASSERT_GE(sample_keys.size(), 1);

    if (sst1.filesize() <= config::pk_index_sstable_sample_interval_bytes) {
        // Small sstable case: should return only start key
        ASSERT_EQ(sample_keys.size(), 1);
        ASSERT_EQ(sample_keys[0], sst1.range().start_key());
    } else {
        // Large sstable case: should return multiple sample keys
        ASSERT_GT(sample_keys.size(), 1);
    }

    // Restore original config
    config::pk_index_sstable_sample_interval_bytes = old_interval;
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_sample_keys_multiple_calls_consistent) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Adjust the threshold to make a smaller sstable qualify as "large"
    auto old_interval = config::pk_index_sstable_sample_interval_bytes;
    config::pk_index_sstable_sample_interval_bytes = 1024; // 1KB

    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable("test_sample_consistent.sst", 0, 1000, &sst1));

    // Call TEST_sample_keys_from_sstable multiple times and verify consistency
    std::vector<std::string> sample_keys1;
    ASSERT_OK(mgr->TEST_sample_keys_from_sstable(sst1, _tablet_metadata, &sample_keys1));

    std::vector<std::string> sample_keys2;
    ASSERT_OK(mgr->TEST_sample_keys_from_sstable(sst1, _tablet_metadata, &sample_keys2));

    // The results should be consistent
    ASSERT_EQ(sample_keys1.size(), sample_keys2.size());
    for (size_t i = 0; i < sample_keys1.size(); i++) {
        ASSERT_EQ(sample_keys1[i], sample_keys2[i]);
    }

    // Restore original config
    config::pk_index_sstable_sample_interval_bytes = old_interval;
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_sample_keys_with_different_intervals) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // Create a sstable with moderate size
    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable("test_sample_intervals.sst", 0, 1000, &sst1));

    // Test with a specific interval
    auto old_interval = config::pk_index_sstable_sample_interval_bytes;
    config::pk_index_sstable_sample_interval_bytes = 2048; // 2KB

    std::vector<std::string> sample_keys_default;
    ASSERT_OK(mgr->TEST_sample_keys_from_sstable(sst1, _tablet_metadata, &sample_keys_default));
    size_t default_sample_count = sample_keys_default.size();

    // Test with smaller interval - should get more samples
    config::pk_index_sstable_sample_interval_bytes = 1024; // 1KB

    std::vector<std::string> sample_keys_smaller;
    ASSERT_OK(mgr->TEST_sample_keys_from_sstable(sst1, _tablet_metadata, &sample_keys_smaller));

    // With smaller interval, should get more (or equal) sample keys
    ASSERT_GE(sample_keys_smaller.size(), default_sample_count);

    // Restore original config
    config::pk_index_sstable_sample_interval_bytes = old_interval;
}

// Verify that for large SSTs, the start_key is always included as the first
// sample key, and no duplicate is introduced by Table::sample_keys (which now
// starts iteration from index 1).
TEST_F(LakePersistentIndexParallelCompactMgrTest, test_sample_keys_large_sstable_start_key_always_first) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    auto old_interval = config::pk_index_sstable_sample_interval_bytes;
    config::pk_index_sstable_sample_interval_bytes = 10; // Very small to ensure many samples

    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable("test_start_key_first.sst", 0, 2000, &sst1));
    ASSERT_GT(sst1.filesize(), config::pk_index_sstable_sample_interval_bytes);

    std::vector<std::string> sample_keys;
    ASSERT_OK(mgr->TEST_sample_keys_from_sstable(sst1, _tablet_metadata, &sample_keys));

    // Must have at least start_key + some sampled keys
    ASSERT_GT(sample_keys.size(), 1);

    // The first key must be exactly the start_key
    ASSERT_EQ(sample_keys[0], sst1.range().start_key());

    // No duplicate: the second key must be strictly greater than start_key
    const sstable::Comparator* cmp = sstable::BytewiseComparator();
    ASSERT_TRUE(cmp->Compare(sample_keys[1], sst1.range().start_key()) > 0);

    // All keys must be unique (no duplicates from start_key + index block sampling)
    for (size_t i = 1; i < sample_keys.size(); i++) {
        ASSERT_TRUE(cmp->Compare(sample_keys[i - 1], sample_keys[i]) < 0) << "Duplicate or out-of-order at index " << i;
    }

    config::pk_index_sstable_sample_interval_bytes = old_interval;
}

// Verify that when parallel compaction tasks are generated from large SSTs,
// the first task's seek_key equals the SST's start_key (not a later sampled key).
// This was the original bug: missing start_key caused the first task to skip
// keys at the beginning of the SST.
TEST_F(LakePersistentIndexParallelCompactMgrTest, test_generate_tasks_large_sstable_seek_range_covers_start_key) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    auto old_interval = config::pk_index_sstable_sample_interval_bytes;
    auto old_threshold = config::pk_index_parallel_compaction_task_split_threshold_bytes;
    config::pk_index_sstable_sample_interval_bytes = 10;
    config::pk_index_parallel_compaction_task_split_threshold_bytes = 1; // Force many tasks

    // Create a large sstable
    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable("test_seek_range_cover.sst", 0, 2000, &sst1));
    ASSERT_GT(sst1.filesize(), config::pk_index_sstable_sample_interval_bytes);

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1});

    std::vector<std::shared_ptr<LakePersistentIndexParallelCompactTask>> tasks;
    mgr->TEST_generate_compaction_tasks(candidates, _tablet_metadata, false, &tasks);

    ASSERT_GE(tasks.size(), 2); // Should have multiple tasks due to small threshold

    // The first task's output must cover the start_key of the SST.
    // Run the first task and check the output range.
    std::vector<PersistentIndexSstablePB> first_output;
    auto cb = std::make_unique<AsyncCompactCB>(mgr->thread_pool()->new_token(ThreadPool::ExecutionMode::CONCURRENT),
                                               [&](const std::vector<PersistentIndexSstablePB>& sstables) {
                                                   first_output = sstables;
                                                   return Status::OK();
                                               });
    tasks[0]->set_cb(cb.get());
    ASSERT_OK(cb->thread_pool_token()->submit(tasks[0]));
    ASSERT_OK(cb->wait_for());

    // The first task's output must include keys starting from the SST's start_key.
    ASSERT_FALSE(first_output.empty());
    ASSERT_EQ(first_output[0].range().start_key(), sst1.range().start_key());

    config::pk_index_sstable_sample_interval_bytes = old_interval;
    config::pk_index_parallel_compaction_task_split_threshold_bytes = old_threshold;
}

// Verify that compaction of a large SST split into parallel tasks produces output
// that covers the full key range without any gaps at the beginning.
TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_large_sstable_no_missing_keys_at_start) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    auto old_interval = config::pk_index_sstable_sample_interval_bytes;
    auto old_threshold = config::pk_index_parallel_compaction_task_split_threshold_bytes;
    config::pk_index_sstable_sample_interval_bytes = 10;
    config::pk_index_parallel_compaction_task_split_threshold_bytes = 1;

    // Create two large overlapping sstables to trigger actual merge
    PersistentIndexSstablePB sst1, sst2;
    ASSERT_OK(create_test_sstable("test_no_gap_1.sst", 0, 1000, &sst1));
    ASSERT_OK(create_test_sstable("test_no_gap_2.sst", 0, 1000, &sst2));

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1});
    candidates.push_back({sst2});

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));

    ASSERT_FALSE(output_sstables.empty());

    // The first output SST must start from the original start_key (no gap at the beginning)
    ASSERT_EQ(output_sstables[0].range().start_key(), sst1.range().start_key());

    // The last output SST must end at the original end_key
    ASSERT_EQ(output_sstables.back().range().end_key(), sst1.range().end_key());

    // Verify output sstables are sorted and non-overlapping:
    // start_key[i] > end_key[i-1] since each task handles a non-overlapping seek range
    const sstable::Comparator* cmp = sstable::BytewiseComparator();
    for (size_t i = 1; i < output_sstables.size(); i++) {
        ASSERT_TRUE(cmp->Compare(output_sstables[i].range().start_key(), output_sstables[i - 1].range().end_key()) > 0)
                << "Output sstables overlap at index " << i;
    }

    // Verify all original keys can be found in the output (no keys lost due to missing start_key)
    for (int k = 0; k < 1000; k++) {
        std::string key = fmt::format("key_{:016X}", k);
        bool found = false;
        for (const auto& out_sst_pb : output_sstables) {
            ASSIGN_OR_ABORT(auto sst, open_sstable(out_sst_pb));
            Slice key_slice(key);
            KeyIndexSet key_indexes;
            key_indexes.insert(0);
            std::vector<IndexValue> values(1, IndexValue(NullIndexValue));
            KeyIndexSet found_key_indexes;
            auto st = sst->multi_get(&key_slice, key_indexes, -1, values.data(), &found_key_indexes);
            if (st.ok() && !found_key_indexes.empty()) {
                found = true;
                break;
            }
        }
        ASSERT_TRUE(found) << "Key " << key << " not found in any output sstable";
    }

    config::pk_index_sstable_sample_interval_bytes = old_interval;
    config::pk_index_parallel_compaction_task_split_threshold_bytes = old_threshold;
}

// Verify that sample_keys from a small sstable still returns the start_key
// (behavior preserved after the fix).
TEST_F(LakePersistentIndexParallelCompactMgrTest, test_sample_keys_small_sstable_returns_start_key) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable("test_small_start_key.sst", 100, 50, &sst1));
    ASSERT_LE(sst1.filesize(), config::pk_index_sstable_sample_interval_bytes);

    std::vector<std::string> sample_keys;
    ASSERT_OK(mgr->TEST_sample_keys_from_sstable(sst1, _tablet_metadata, &sample_keys));

    // For small sstables, should return exactly one key: the start_key
    ASSERT_EQ(sample_keys.size(), 1);
    ASSERT_EQ(sample_keys[0], sst1.range().start_key());
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_with_tablet_range_filtering) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // 1. Setup Tablet Metadata with a specific range [100, 200)
    _tablet_metadata->mutable_schema()->set_primary_key_encoding_type(PK_ENCODING_TYPE_V2);
    auto* range = _tablet_metadata->mutable_range();
    auto* lower = range->mutable_lower_bound();
    auto* v_lower = lower->add_values();
    v_lower->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
    v_lower->set_value("100");
    range->set_lower_bound_included(true);

    auto* upper = range->mutable_upper_bound();
    auto* v_upper = upper->add_values();
    v_upper->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
    v_upper->set_value("200");
    range->set_upper_bound_included(false);

    // 2. Create an SST with rows [50, 250)
    PersistentIndexSstablePB sst1;
    ASSERT_OK(create_test_sstable_with_pk("test_sst_1.sst", 50, 200, &sst1, true /* shared */));

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1});

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));

    // 3. Verify output
    // The output should only contain rows in [100, 200).
    // Since the original SST was [50, 250), it must be rewritten (not moved).
    ASSERT_EQ(output_sstables.size(), 1);
    ASSERT_NE(output_sstables[0].filename(), sst1.filename());

    // Check range of output SST
    // The keys are encoded INTs. We can't directly compare with "100" string.
    // But we can check if they match the encoded values of 100 and 199.
    ASSERT_EQ(output_sstables[0].range().start_key(), encode_int_key(100));
    ASSERT_EQ(output_sstables[0].range().end_key(), encode_int_key(199));
}

// A shared index file is rewritten even when it already lies inside the tablet range: moving it would keep a file
// that the split sibling still references.
TEST_F(LakePersistentIndexParallelCompactMgrTest, test_shared_fileset_inside_tablet_range_is_rewritten) {
    set_tablet_range(100, 200);
    PersistentIndexSstablePB sst;
    ASSERT_OK(create_test_sstable_with_pk("shared_inside.sst", 120, 50, &sst, true /* shared */));
    expect_lone_sstable_rewritten(sst, 120, 169);
}

// An index file that lacks an end key cannot be placed among the sampled split points, so the compaction runs as one
// task over every input instead of dropping that file.
TEST_F(LakePersistentIndexParallelCompactMgrTest, test_sstable_missing_an_end_key_runs_unsplit) {
    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());
    set_tablet_range(100, 200);

    PersistentIndexSstablePB valid;
    PersistentIndexSstablePB no_end_key;
    ASSERT_OK(create_test_sstable_with_pk("valid.sst", 100, 50, &valid));
    ASSERT_OK(create_test_sstable_with_pk("no_end_key.sst", 150, 50, &no_end_key));
    no_end_key.mutable_range()->clear_end_key();
    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({valid});
    candidates.push_back({no_end_key});

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, true, &output_sstables));

    for (int32_t k = 100; k < 200; k++) {
        const std::string key = encode_int_key(k);
        bool found = false;
        for (const auto& out_sst_pb : output_sstables) {
            ASSIGN_OR_ABORT(auto sst, open_sstable(out_sst_pb));
            Slice key_slice(key);
            KeyIndexSet key_indexes;
            key_indexes.insert(0);
            std::vector<IndexValue> values(1, IndexValue(NullIndexValue));
            KeyIndexSet found_key_indexes;
            auto st = sst->multi_get(&key_slice, key_indexes, -1, values.data(), &found_key_indexes);
            if (st.ok() && !found_key_indexes.empty()) {
                found = true;
                break;
            }
        }
        ASSERT_TRUE(found) << "Key " << k << " not found in any output sstable";
    }
}

// A lone private index file without a key range is rewritten rather than moved, so the output declares a range.
TEST_F(LakePersistentIndexParallelCompactMgrTest, test_lone_private_sstable_without_range_is_rewritten) {
    set_tablet_range(std::nullopt, 200);
    PersistentIndexSstablePB sst;
    ASSERT_OK(create_test_sstable_with_pk("no_range.sst", 50, 100, &sst));
    sst.clear_range();
    expect_lone_sstable_rewritten(sst, 50, 149);
}

// A private index file that reaches outside the tablet range is clipped to it rather than moved as is.
TEST_F(LakePersistentIndexParallelCompactMgrTest, test_private_sstable_outside_tablet_range_is_clipped) {
    set_tablet_range(100, 200);
    PersistentIndexSstablePB sst;
    ASSERT_OK(create_test_sstable_with_pk("private_out.sst", 150, 100, &sst, false /* shared */));
    expect_lone_sstable_rewritten(sst, 150, 199);
}

TEST_F(LakePersistentIndexParallelCompactMgrTest, test_compact_with_multi_column_tablet_range_filtering) {
    // Setup tablet metadata with 2 key columns
    _tablet_metadata = std::make_shared<TabletMetadata>();
    _tablet_metadata->set_id(next_id());
    _tablet_metadata->set_version(1);
    _tablet_metadata->set_enable_persistent_index(true);
    _tablet_metadata->set_persistent_index_type(PersistentIndexTypePB::CLOUD_NATIVE);

    auto schema = _tablet_metadata->mutable_schema();
    schema->set_id(next_id());
    schema->set_num_short_key_columns(2);
    schema->set_keys_type(PRIMARY_KEYS);
    auto c0 = schema->add_column();
    c0->set_unique_id(next_id());
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);
    auto c1 = schema->add_column();
    c1->set_unique_id(next_id());
    c1->set_name("c1");
    c1->set_type("VARCHAR");
    c1->set_is_key(true);
    c1->set_is_nullable(false);
    auto c2 = schema->add_column();
    c2->set_unique_id(next_id());
    c2->set_name("c2");
    c2->set_type("INT");
    c2->set_is_key(false);
    c2->set_is_nullable(false);
    schema->set_primary_key_encoding_type(PK_ENCODING_TYPE_V2);

    auto mgr = std::make_unique<LakePersistentIndexParallelCompactMgr>(_tablet_mgr.get());
    ASSERT_OK(mgr->init());

    // 1. Setup Tablet Metadata with range [ (100, "abc"), (200, "def") )
    auto* range = _tablet_metadata->mutable_range();
    auto* lower = range->mutable_lower_bound();
    auto* v_lower1 = lower->add_values();
    v_lower1->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
    v_lower1->set_value("100");
    auto* v_lower2 = lower->add_values();
    v_lower2->mutable_type()->CopyFrom(TYPE_VARCHAR_DESC.to_protobuf());
    v_lower2->set_value("abc");
    range->set_lower_bound_included(true);

    auto* upper = range->mutable_upper_bound();
    auto* v_upper1 = upper->add_values();
    v_upper1->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
    v_upper1->set_value("200");
    auto* v_upper2 = upper->add_values();
    v_upper2->mutable_type()->CopyFrom(TYPE_VARCHAR_DESC.to_protobuf());
    v_upper2->set_value("def");
    range->set_upper_bound_included(false);

    // 2. Create an SST with data that spans across the range
    sstable::Options options;
    std::string filename = "test_multi_col.sst";
    std::string filepath = _tablet_mgr->sst_location(_tablet_metadata->id(), filename);
    ASSIGN_OR_ABORT(auto wf, fs::new_writable_file(filepath));
    sstable::TableBuilder builder(options, wf.get());

    std::vector<ColumnId> pk_columns = {0, 1};
    auto pkey_schema = ChunkHelper::convert_schema(TabletSchema::create(_tablet_metadata->schema()), pk_columns);

    auto encode_key = [&](int32_t v1, const std::string& v2) {
        auto chunk = std::make_unique<Chunk>();
        auto col1 = ColumnTestHelper::build_column<int32_t>({v1});
        chunk->append_column(std::move(col1), (SlotId)0);
        auto col2 = ColumnHelper::create_column(TYPE_VARCHAR_DESC, false);
        col2->append_datum(Datum(Slice(v2)));
        chunk->append_column(std::move(col2), (SlotId)1);

        MutableColumnPtr pk_column;
        EXPECT_OK(
                PrimaryKeyEncoder::create_column(pkey_schema, &pk_column, PrimaryKeyEncodingType::PK_ENCODING_TYPE_V2));
        PrimaryKeyEncoder::encode(pkey_schema, *chunk, 0, 1, pk_column.get(),
                                  PrimaryKeyEncodingType::PK_ENCODING_TYPE_V2);
        return ColumnHelper::get_binary_column(pk_column.get())->get_slice(0).to_string();
    };

    // Add keys: (50, "xxx"), (100, "abc"), (150, "mmm"), (200, "def"), (250, "yyy")
    std::vector<std::pair<int32_t, std::string>> test_keys = {
            {50, "xxx"}, {100, "abc"}, {150, "mmm"}, {200, "def"}, {250, "yyy"}};
    for (const auto& k : test_keys) {
        std::string encoded_key = encode_key(k.first, k.second);
        IndexValuesWithVerPB val_pb;
        auto* v = val_pb.add_values();
        v->set_version(1);
        v->set_rssid(1);
        v->set_rowid(1);
        builder.Add(Slice(encoded_key), val_pb.SerializeAsString());
    }
    ASSERT_OK(builder.Finish());
    ASSERT_OK(wf->close());

    PersistentIndexSstablePB sst1;
    sst1.set_filename(filename);
    sst1.set_filesize(builder.FileSize());
    sst1.mutable_range()->set_start_key(builder.KeyRange().first.to_string());
    sst1.mutable_range()->set_end_key(builder.KeyRange().second.to_string());
    sst1.set_shared(true);
    auto fileset_id = UniqueId::gen_uid();
    sst1.mutable_fileset_id()->CopyFrom(fileset_id.to_proto());

    std::vector<std::vector<PersistentIndexSstablePB>> candidates;
    candidates.push_back({sst1});

    std::vector<PersistentIndexSstablePB> output_sstables;
    ASSERT_OK(mgr->compact(candidates, _tablet_metadata, false, &output_sstables));

    // 3. Verify output
    // Should only contain (100, "abc") and (150, "mmm").
    // (50, "xxx") is before lower bound.
    // (200, "def") is the upper bound (exclusive).
    // (250, "yyy") is after upper bound.
    ASSERT_EQ(output_sstables.size(), 1);
    ASSERT_EQ(output_sstables[0].range().start_key(), encode_key(100, "abc"));
    ASSERT_EQ(output_sstables[0].range().end_key(), encode_key(150, "mmm"));
}

// A merge task runs on the index compaction pool, whose threads carry no remote read context: it reads as the work that
// created it -- a compaction, or the publish that compacts the index early -- and as a load of its own without one.
TEST(LakePersistentIndexParallelCompactTaskTest, reads_as_the_work_that_created_it) {
    const auto compaction = RemoteReadContext::for_background(RemoteReadContext::Workload::COMPACTION, 42);
    std::unique_ptr<LakePersistentIndexParallelCompactTask> task;
    {
        ScopedRemoteReadContext scope(compaction);
        task = std::make_unique<LakePersistentIndexParallelCompactTask>(
                std::vector<std::vector<PersistentIndexSstablePB>>{}, nullptr, nullptr, false, UniqueId::gen_uid(),
                SstSeekRange());
    }
    EXPECT_TRUE(task->_remote_read.is_set);
    EXPECT_EQ(RemoteReadContext::Workload::COMPACTION, task->_remote_read.workload);
    EXPECT_EQ(42, task->_remote_read.flow_id);

    const auto publish = RemoteReadContext::for_load(7);
    {
        ScopedRemoteReadContext scope(publish);
        task = std::make_unique<LakePersistentIndexParallelCompactTask>(
                std::vector<std::vector<PersistentIndexSstablePB>>{}, nullptr, nullptr, false, UniqueId::gen_uid(),
                SstSeekRange());
    }
    EXPECT_EQ(RemoteReadContext::Workload::LOAD, task->_remote_read.workload);
    EXPECT_EQ(7, task->_remote_read.flow_id);

    task = std::make_unique<LakePersistentIndexParallelCompactTask>(
            std::vector<std::vector<PersistentIndexSstablePB>>{}, nullptr, nullptr, false, UniqueId::gen_uid(),
            SstSeekRange());
    EXPECT_TRUE(task->_remote_read.is_set);
    EXPECT_EQ(RemoteReadContext::Workload::LOAD, task->_remote_read.workload);
    EXPECT_EQ(0, task->_remote_read.flow_id);
}

} // namespace starrocks::lake
