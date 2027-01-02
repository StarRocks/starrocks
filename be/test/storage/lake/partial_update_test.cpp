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

#include <gtest/gtest.h>

#include <numeric>
#include <random>

#include "column/array_column.h"
#include "column/chunk.h"
#include "column/datum_convert.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/json_column.h"
#include "column/schema.h"
#include "column/vectorized_fwd.h"
#include "common/config.h"
#include "common/logging.h"
#include "fs/fs.h"
#include "fs/key_cache.h"
#include "gutil/strings/substitute.h"
#include "storage/chunk_helper.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/metacache.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/test_util.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_options.h"
#include "storage/tablet_schema.h"
#include "testutil/assert.h"
#include "testutil/id_generator.h"
#include "testutil/sync_point.h"
#include "util/json.h"

namespace starrocks::lake {

class LakePartialUpdateTestBase : public TestBase {
public:
    explicit LakePartialUpdateTestBase(const char* test_directory) : TestBase(test_directory) {
        _tablet_metadata = std::make_shared<TabletMetadata>();
        _tablet_metadata->set_id(next_id());
        _tablet_metadata->set_version(1);
        _tablet_metadata->set_next_rowset_id(1);
        //
        //  | column | type | KEY | NULL |
        //  +--------+------+-----+------+
        //  |   c0   |  INT | YES |  NO  |
        //  |   c1   |  INT | NO  |  NO  |
        //  |   c2   |  INT | NO  |  NO  |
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
            c1->set_is_nullable(true);
            c1->set_aggregation("REPLACE");
        }
        auto c2 = schema->add_column();
        {
            c2->set_unique_id(next_id());
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(true);
            c2->set_aggregation("REPLACE");
            c2->set_default_value("10");
        }

        _slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
        _slots.emplace_back(1, "c1", TypeDescriptor{LogicalType::TYPE_INT});
        _slot_pointers.emplace_back(&_slots[0]);
        _slot_pointers.emplace_back(&_slots[1]);

        _slot_cid_map.emplace(0, 0);
        _slot_cid_map.emplace(1, 1);
        _slot_cid_map.emplace(2, 2);

        _tablet_schema = TabletSchema::create(*schema);
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
        _partial_schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema, {0, 1}));
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
        CHECK_OK(_tablet_mgr->create_schema_file(_tablet_metadata->id(), _tablet_metadata->schema()));
    }

    void TearDown() override {
        // check primary index cache's ref
        EXPECT_TRUE(_update_mgr->TEST_check_primary_index_cache_ref(_tablet_metadata->id(), 1));
        ExecEnv::GetInstance()->delete_file_thread_pool()->wait();
        // check trash files already removed
        for (const auto& file : _trash_files) {
            EXPECT_FALSE(fs::path_exist(file));
        }
        remove_test_dir_or_die();
    }

    Chunk generate_data(int64_t chunk_size, int shift, bool partial, int update_ratio) {
        std::vector<int> v0(chunk_size);
        std::vector<int> v1(chunk_size);
        std::vector<int> v2(chunk_size);
        for (int i = 0; i < chunk_size; i++) {
            v0[i] = i + shift * chunk_size;
        }
        auto rng = std::default_random_engine{};
        std::shuffle(v0.begin(), v0.end(), rng);
        for (int i = 0; i < chunk_size; i++) {
            v1[i] = v0[i] * update_ratio;
        }

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));

        if (!partial) {
            for (int i = 0; i < chunk_size; i++) {
                v2[i] = v0[i] * 4;
            }
            auto c2 = Int32Column::create();
            c2->append_numbers(v2.data(), v2.size() * sizeof(int));
            return Chunk({std::move(c0), std::move(c1), std::move(c2)}, _slot_cid_map);
        } else {
            return Chunk({std::move(c0), std::move(c1)}, _slot_cid_map);
        }
    }

    int64_t check(int64_t version, std::function<bool(int c0, int c1, int c2)> check_fn) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkHelper::new_chunk(*_schema, 128);
        int64_t ret = 0;
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            ret += chunk->num_rows();
            auto cols = chunk->columns();
            for (int i = 0; i < chunk->num_rows(); i++) {
                EXPECT_TRUE(check_fn(cols[0]->get(i).get_int32(), cols[1]->get(i).get_int32(),
                                     cols[2]->get(i).get_int32()));
            }
            chunk->reset();
        }
        return ret;
    }

protected:
    constexpr static const int kChunkSize = 12;

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    std::shared_ptr<Schema> _partial_schema;
    int64_t _partition_id = 4561;
    std::vector<std::string> _trash_files;
    std::vector<SlotDescriptor> _slots;
    std::vector<SlotDescriptor*> _slot_pointers;
    Chunk::SlotHashMap _slot_cid_map;
};

class LakePartialUpdateTest : public LakePartialUpdateTestBase, testing::WithParamInterface<PrimaryKeyParam> {
public:
    LakePartialUpdateTest() : LakePartialUpdateTestBase(kTestDirectory) {}

    void SetUp() override {
        _tablet_metadata->set_enable_persistent_index(GetParam().enable_persistent_index);
        _tablet_metadata->set_persistent_index_type(GetParam().persistent_index_type);
        LakePartialUpdateTestBase::SetUp();
    }
    constexpr static const char* const kTestDirectory = "test_lake_partial_update";
};

TEST_P(LakePartialUpdateTest, test_write) {
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 3);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    // partial update
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(GetParam().partial_update_mode)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
            if (i == 0) {
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 1);
            } else {
                // move old .cols files into orphan files.
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 2);
            }
        } else {
            EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 1);
        }
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    } else {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
    }
    EXPECT_TRUE(_update_mgr->update_state_mem_tracker()->consumption() == 0);
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

// Regression test: when a partial update orphans a bundled segment, the orphan_files entry must be
// flagged shared so vacuum's cross-tablet alive-check protects it.
//
// Under file bundling one physical .dat holds the segments of several sibling tablets, and a
// segment's shared-ness is encoded by bundle_file_offset (not the `shared` flag). The orphan
// FileMetaPB only carries `shared`, so the orphan-producing paths must set it to
// is_shared_segment() = shared || has_bundle_file_offset(). Otherwise collect_garbage_files sees
// file.shared()==false, routes the orphan to the plain deleter, and deletes the physical bundle
// file even while a sibling tablet still references it in a live rowset -- wedging that publish.
//
// This test stamps a bundle_file_offset onto a row-mode partial update segment (as a bundled load
// records it), publishes so rewrite_segment orphans the raw segment, and asserts the orphaned
// segment is flagged shared.
TEST_P(LakePartialUpdateTest, test_bundled_orphan_segment_marked_shared) {
    // Column mode orphans the partial-column update segment via a different path; this test targets
    // the row-mode rewrite orphan path.
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        return;
    }

    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 3);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

    // 1. Normal full write so the partial update has base rows to rewrite against.
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // 2. Row-mode partial update write (num_rows > 0 so rewrite_segment rewrites + orphans the raw
    //    segment); do not publish yet.
    auto txn_id = next_id();
    {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(GetParam().partial_update_mode)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }

    // 3. Simulate file bundling: stamp bundle_file_offset onto the written segment(s). Offset 0 keeps
    //    the standalone segment file readable; num_rows is left intact so the rewrite runs normally.
    std::set<std::string> bundled_segments;
    {
        ASSIGN_OR_ABORT(auto original_txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        auto new_txn_log = std::make_shared<TxnLogPB>(*original_txn_log);
        auto* rowset = new_txn_log->mutable_op_write()->mutable_rowset();
        ASSERT_GT(rowset->segments_size(), 0);
        rowset->clear_bundle_file_offsets();
        for (int i = 0; i < rowset->segments_size(); i++) {
            bundled_segments.insert(rowset->segments(i));
            rowset->add_bundle_file_offsets(0);
        }
        ASSERT_OK(_tablet_mgr->put_txn_log(new_txn_log));
    }

    // 4. Publish. rewrite_segment rewrites the bundled segment and orphans the raw one.
    ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
    version++;

    // 5. The orphaned raw bundle segment must be flagged shared for vacuum's alive-check.
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    int checked = 0;
    for (const auto& file : metadata->orphan_files()) {
        if (bundled_segments.count(file.name()) > 0) {
            checked++;
            EXPECT_TRUE(file.shared()) << "orphaned bundle segment must be flagged shared: " << file.name();
        }
    }
    EXPECT_EQ(checked, static_cast<int>(bundled_segments.size()))
            << "every bundled segment should have been orphaned by the rewrite";
}

// This test case covers the following logic:
// - with_default branch in get_column_values() (default values and column_to_expr_value override)
// - Column mode generates DCG then switches to row mode, triggering need_dcg_check and DCG loading paths
TEST_P(LakePartialUpdateTest, test_dcg_then_row_mode_with_default_and_expr_override) {
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk_partial_same_keys = generate_data(kChunkSize, 0, true, 3);

    // Construct a batch of "new primary key" partial update data, containing only (c0, c1)
    // c0 = i + kChunkSize, c1 = i * 3 (values don't matter much, keeping consistent ratio with generate_data)
    std::vector<int> new_keys(kChunkSize);
    std::vector<int> new_vals(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        new_keys[i] = i + kChunkSize;
        new_vals[i] = new_keys[i] * 3;
    }
    auto c0_new = Int32Column::create();
    auto c1_new = Int32Column::create();
    c0_new->append_numbers(new_keys.data(), new_keys.size() * sizeof(int));
    c1_new->append_numbers(new_vals.data(), new_vals.size() * sizeof(int));
    Chunk chunk_partial_new_keys({c0_new, c1_new}, _slot_cid_map);

    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

    // 1) Basic full writes (3 versions)
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // 2) Column mode (COLUMN_UPDATE_MODE) partial update, generating DCG
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPDATE_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_partial_same_keys, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // 3) Row mode (ROW_MODE) partial update (same primary keys), only providing (c0, c1), triggering need_dcg_check and DCG loading
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::ROW_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_partial_same_keys, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // 4) Row mode (ROW_MODE) partial update (new primary keys), covering with_default branch, and overriding default values via column_to_expr_value
    {
        std::map<std::string, std::string> expr_overrides;
        // Override the default value of unprovided column c2 from schema default (10) to 77
        expr_overrides.emplace("c2", "77");

        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::ROW_MODE)
                                                   .set_column_to_expr_value(&expr_overrides)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_partial_new_keys, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Verification:
    // - Old primary keys [0, kChunkSize) still satisfy c1 = c0*3, c2 = c0*4
    // - New primary keys [kChunkSize, 2*kChunkSize) satisfy c1 = c0*3, and c2 is overridden by expr to 77
    ASSERT_EQ(kChunkSize * 2, check(version, [&](int c0, int c1, int c2) {
                  if (c0 < kChunkSize) {
                      return (c1 == c0 * 3) && (c2 == c0 * 4);
                  } else if (c0 < kChunkSize * 2) {
                      return (c1 == c0 * 3) && (c2 == 77);
                  }
                  return false;
              }));
}

TEST_P(LakePartialUpdateTest, test_partial_update_with_condition) {
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        return;
    }

    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    std::vector<Chunk> chunks(3);
    chunks[0] = generate_data(kChunkSize, 0, true, 2);
    chunks[1] = generate_data(kChunkSize, 0, true, 3);
    chunks[2] = generate_data(kChunkSize, 0, true, 4);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    // 0. partial update with condition less than merge condition val
    // 1. partial update with condition equal to merge condition val
    // 2. partial update with condition greater than merge condition val
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(GetParam().partial_update_mode)
                                                   .set_merge_condition("c1")
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunks[i], indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        if (i == 0 || i == 1) {
            ASSERT_EQ(kChunkSize,
                      check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
        } else {
            ASSERT_EQ(kChunkSize,
                      check(version, [](int c0, int c1, int c2) { return (c0 * 4 == c1) && (c0 * 4 == c2); }));
        }
    }
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePartialUpdateTest, test_dcg_not_found_and_fallback_to_segment) {
    // Prepare base full data
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 2; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Column mode update on one column to create DCG for c1 only
    auto partial_c1 = generate_data(kChunkSize, 0, true, 7); // (c0, c1)
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPDATE_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(partial_c1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Row mode read to fetch unmodified c2: we provide (c0, c1) so the writer schema matches slots (2 columns),
    // and get_column_values() will read unmodified c2. Since DCG has only c1, reading c2 triggers DCG NotFound fallback.
    std::vector<int> keys_only(kChunkSize);
    std::vector<int> c1_vals(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        keys_only[i] = i;
        c1_vals[i] = i * 7; // consistent with partial_c1 ratio
    }
    auto c0_col = Int32Column::create();
    auto c1_col = Int32Column::create();
    c0_col->append_numbers(keys_only.data(), keys_only.size() * sizeof(int));
    c1_col->append_numbers(c1_vals.data(), c1_vals.size() * sizeof(int));
    Chunk::SlotHashMap slot_kv;
    slot_kv[0] = 0; // c0
    slot_kv[1] = 1; // c1
    Chunk keys_c1_chunk({std::move(c0_col), std::move(c1_col)}, slot_kv);

    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::ROW_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(keys_c1_chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Verify c2 is still from original segment (fallback) or default, and c1 reflects DCG update
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c1 == c0 * 7) && (c2 == c0 * 4); }));
}

// Explicitly test DCG column file missing: column_file_by_idx returns a path but the file is removed,
// so new_dcg_segment fails and get_column_values should surface an InternalError during publish.
TEST_P(LakePartialUpdateTest, test_dcg_segment_missing_files_returns_error) {
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto partial_c1 = generate_data(kChunkSize, 0, true, 7); // (c0, c1) to generate DCG for c1
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

    // Base full write
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Column mode partial update to create DCG
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPDATE_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(partial_c1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Remove generated DCG column files with absolute path to force Segment::open failure inside new_dcg_segment
    {
        ASSIGN_OR_ABORT(auto md, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        for (const auto& kv : md->dcg_meta().dcgs()) {
            const auto& dcg_ver = kv.second;
            for (const auto& rel : dcg_ver.column_files()) {
                auto abs = _tablet_mgr->segment_location(tablet_id, rel);
                (void)fs::remove(abs);
            }
        }
    }

    // Row mode partial update providing only primary keys with single-column slots,
    // so c1,c2 are unmodified and need to be read; c1 prefers DCG -> error
    std::vector<int> keys_only(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) keys_only[i] = i;
    auto c0_only = Int32Column::create();
    c0_only->append_numbers(keys_only.data(), keys_only.size() * sizeof(int));
    Chunk::SlotHashMap slot_only;
    slot_only[0] = 0; // only c0
    Chunk c0_only_chunk({std::move(c0_only)}, slot_only);
    // Build local slot descriptors with single column (c0) to match chunk schema
    std::vector<SlotDescriptor> local_slots;
    local_slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
    std::vector<SlotDescriptor*> local_slot_ptrs;
    local_slot_ptrs.emplace_back(&local_slots[0]);

    StatusOr<TabletMetadataPtr> pub_st = Status::OK();
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&local_slot_ptrs)
                                                   .set_partial_update_mode(PartialUpdateMode::ROW_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(c0_only_chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        pub_st = publish_single_version(tablet_id, version + 1, txn_id);
    }
    // Expect publish failed due to DCG segment open failure
    ASSERT_FALSE(pub_st.status().ok());
}

TEST_P(LakePartialUpdateTest, test_write_multi_segment) {
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 3);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    // partial update, and make it generate two segment files in one rowset
    const int64_t old_size = config::write_buffer_size;
    config::write_buffer_size = 1;
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(GetParam().partial_update_mode)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
            if (i == 0) {
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 2);
            } else {
                // move old .cols into orphan files.
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 3);
            }
        } else {
            EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 2);
        }
    }
    config::write_buffer_size = old_size;
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    } else {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
        // check segment size in last metadata
        EXPECT_EQ(new_tablet_metadata->rowsets(5).segments_size(), 2);
    }
    EXPECT_TRUE(_update_mgr->update_state_mem_tracker()->consumption() == 0);
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePartialUpdateTest, test_write_multi_segment_by_diff_val) {
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 5);
    auto chunk2 = generate_data(kChunkSize, 0, true, 6);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    // partial update, and make it generate two segment files in one rowset
    const int64_t old_size = config::write_buffer_size;
    config::write_buffer_size = 1;
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(GetParam().partial_update_mode)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(chunk2, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
            if (i == 0) {
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 2);
            } else {
                // move old .cols into orphan files.
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 3);
            }
        } else {
            EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 2);
        }
    }
    config::write_buffer_size = old_size;
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 6 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    } else {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
        // check segment size in last metadata
        EXPECT_EQ(new_tablet_metadata->rowsets(5).segments_size(), 2);
    }
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePartialUpdateTest, test_resolve_conflict) {
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 5);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    std::vector<int64_t> txn_ids;
    // concurrent partial update
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        txn_ids.push_back(txn_id);
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(GetParam().partial_update_mode)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }
    // publish in order
    for (auto txn_id : txn_ids) {
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        if (GetParam().partial_update_mode != PartialUpdateMode::COLUMN_UPDATE_MODE) {
            EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 1);
        }
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 5 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().partial_update_mode != PartialUpdateMode::COLUMN_UPDATE_MODE) {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
    }
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePartialUpdateTest, test_resolve_conflict_multi_segment) {
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 5);
    auto chunk2 = generate_data(kChunkSize, 0, true, 6);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    // partial update, and make it generate two segment files in one rowset
    const int64_t old_size = config::write_buffer_size;
    config::write_buffer_size = 1;
    std::vector<int64_t> txn_ids;
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        txn_ids.push_back(txn_id);
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(GetParam().partial_update_mode)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(chunk2, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }
    // publish in order
    for (auto txn_id : txn_ids) {
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    config::write_buffer_size = old_size;
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 6 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    } else {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
        // check segment size in last metadata
        EXPECT_EQ(new_tablet_metadata->rowsets(5).segments_size(), 2);
    }
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePartialUpdateTest, test_resolve_conflict2) {
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 5);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    SyncPoint::GetInstance()->SetCallBack("TabletManager::skip_cache_latest_metadata",
                                          [](void* arg) { *(bool*)arg = true; });
    SyncPoint::GetInstance()->EnableProcessing();

    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::skip_cache_latest_metadata");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    std::vector<int64_t> txn_ids;
    // concurrent partial update
    for (int i = 0; i < 2; i++) {
        auto txn_id = next_id();
        txn_ids.push_back(txn_id);
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(GetParam().partial_update_mode)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
            if (i == 0) {
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 1);
            } else {
                // move old .cols into orphan files.
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 2);
            }
        } else {
            EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 1);
        }
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 5 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    } else {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 5);
    }
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePartialUpdateTest, test_write_with_index_reload) {
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 3);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    // remove pk index, to make it reload again
    _update_mgr->try_remove_primary_index_cache(tablet_id);

    // partial update
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(GetParam().partial_update_mode)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
            if (i == 0) {
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 1);
            } else {
                // move old .cols into orphan files.
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 2);
            }
        } else {
            EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 1);
        }
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    } else {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
    }
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::CLOUD_NATIVE) {
        auto sstable_meta = new_tablet_metadata->sstable_meta();
        for (auto& sstable : sstable_meta.sstables()) {
            EXPECT_GT(sstable.max_rss_rowid(), 0);
        }
    }
}

TEST_P(LakePartialUpdateTest, test_partial_update_publish_retry) {
    if (GetParam().enable_persistent_index) return;
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 3);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 1);

    // partial update
    auto txn_id = next_id();
    {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(GetParam().partial_update_mode)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();

        // The tablet metadata may be saved with the legacy headerless format or the checksummed
        // header format depending on lake_enable_protobuf_file_checksum, so inject on both.
        SyncPoint::GetInstance()->SetCallBack("ProtobufFile::save:serialize", [](void* arg) { *(bool*)arg = false; });
        SyncPoint::GetInstance()->SetCallBack("ProtobufFileWithHeader::save:serialize",
                                              [](void* arg) { *(bool*)arg = false; });
        SyncPoint::GetInstance()->EnableProcessing();
        ASSERT_ERROR(publish_single_version(tablet_id, version + 1, txn_id).status());
        SyncPoint::GetInstance()->ClearCallBack("ProtobufFile::save:serialize");
        SyncPoint::GetInstance()->ClearCallBack("ProtobufFileWithHeader::save:serialize");
        SyncPoint::GetInstance()->DisableProcessing();
    }
    // retry publish again
    ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
    _tablet_mgr->prune_metacache();
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
}

TEST_P(LakePartialUpdateTest, test_concurrent_write_publish) {
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 5);
    auto chunk2 = generate_data(kChunkSize, 0, true, 6);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        ++version;
    }
    // partial update
    std::thread t1([&]() {
        for (int i = 0; i < 100; ++i) {
            auto txn_id1 = next_id();
            ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                       .set_tablet_manager(_tablet_mgr.get())
                                                       .set_tablet_id(tablet_id)
                                                       .set_txn_id(txn_id1)
                                                       .set_partition_id(_partition_id)
                                                       .set_mem_tracker(_mem_tracker.get())
                                                       .set_schema_id(_tablet_schema->id())
                                                       .set_slot_descriptors(&_slot_pointers)
                                                       .set_partial_update_mode(GetParam().partial_update_mode)
                                                       .build());
            ASSERT_OK(delta_writer->open());
            ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
            ASSERT_OK(delta_writer->finish_with_txnlog());
            delta_writer->close();
            ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id1).status());
            version++;
        }
    });

    // partial update
    std::thread t2([&]() {
        for (int i = 0; i < 100; ++i) {
            const int64_t old_size = config::write_buffer_size;
            config::write_buffer_size = 1;
            const int64_t old_mem_usage = config::l0_max_mem_usage;
            config::l0_max_mem_usage = 1;
            auto txn_id2 = next_id() + 1000;
            ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                       .set_tablet_manager(_tablet_mgr.get())
                                                       .set_tablet_id(tablet_id)
                                                       .set_txn_id(txn_id2)
                                                       .set_partition_id(_partition_id)
                                                       .set_mem_tracker(_mem_tracker.get())
                                                       .set_schema_id(_tablet_schema->id())
                                                       .set_slot_descriptors(&_slot_pointers)
                                                       .set_partial_update_mode(GetParam().partial_update_mode)
                                                       .build());
            ASSERT_OK(delta_writer->open());
            ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
            ASSERT_OK(delta_writer->write(chunk2, indexes.data(), indexes.size()));
            ASSERT_OK(delta_writer->finish_with_txnlog());
            delta_writer->close();
            config::write_buffer_size = old_size;
            config::l0_max_mem_usage = old_mem_usage;
        }
    });
    t1.join();
    t2.join();
}

TEST_P(LakePartialUpdateTest, test_batch_publish) {
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 3);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));

    auto base_version = version;
    std::vector<int64_t> txn_ids(3);
    for (int i = 0; i < 3; i++) {
        int64_t txn_id = next_id();
        txn_ids[i] = txn_id;
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(GetParam().partial_update_mode)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }
    auto new_version = base_version + 3;

    ASSERT_OK(batch_publish(tablet_id, base_version, new_version, txn_ids).status());

    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, new_version));
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 1);
        // 3 .dat + 2 .cols
        EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 5);
    } else {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 4);
        EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 3);
    }
    _tablet_mgr->prune_metacache();
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    _update_mgr->try_remove_primary_index_cache(tablet_id);

    // publish again
    ASSERT_OK(batch_publish(tablet_id, base_version, new_version, txn_ids).status());
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, new_version));
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 1);
    } else {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 4);
    }
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        // 3 .dat + 2 .cols
        EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 5);
    } else {
        EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 3);
    }
}

<<<<<<< HEAD
INSTANTIATE_TEST_SUITE_P(
        LakePartialUpdateTest, LakePartialUpdateTest,
        ::testing::Values(PrimaryKeyParam{true}, PrimaryKeyParam{false},
                          PrimaryKeyParam{true, PersistentIndexTypePB::CLOUD_NATIVE},
                          PrimaryKeyParam{.enable_persistent_index = true,
                                          .partial_update_mode = PartialUpdateMode::COLUMN_UPDATE_MODE},
                          PrimaryKeyParam{.enable_persistent_index = false,
                                          .partial_update_mode = PartialUpdateMode::COLUMN_UPDATE_MODE}));
=======
TEST_P(LakePartialUpdateTest, test_row_mode_partial_update_reads_base_segment_through_metacache) {
    if (GetParam().partial_update_mode != PartialUpdateMode::ROW_MODE) {
        GTEST_SKIP() << "Only row mode reads base segments through UpdateManager::get_column_values";
    }

    const bool saved_use_segment_cache = config::lake_pk_partial_update_use_segment_cache;
    DeferOp restore_config([&]() { config::lake_pk_partial_update_use_segment_cache = saved_use_segment_cache; });

    // A row-mode partial update rewrites the rows it touches into a fresh segment, so consecutive
    // updates of the *same* keys would each read a different file. Updating three disjoint key ranges
    // instead leaves the untouched rows in the base segment, which is therefore read by all three.
    constexpr int kRangeSize = kChunkSize / 3;
    static_assert(kChunkSize % 3 == 0);
    auto chunk_full = generate_data(kChunkSize, 0, false, 3);
    auto chunk_range0 = generate_data(kRangeSize, 0, true, 5);
    auto chunk_range1 = generate_data(kRangeSize, 1, true, 5);
    auto chunk_range2 = generate_data(kRangeSize, 2, true, 5);

    const auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;

    auto write_and_publish = [&](const Chunk& chunk, bool row_mode_partial_update) {
        std::vector<uint32_t> indexes(chunk.num_rows());
        std::iota(indexes.begin(), indexes.end(), 0);
        const auto txn_id = next_id();
        DeltaWriterBuilder builder;
        builder.set_tablet_manager(_tablet_mgr.get())
                .set_tablet_id(tablet_id)
                .set_txn_id(txn_id)
                .set_partition_id(_partition_id)
                .set_mem_tracker(_mem_tracker.get())
                .set_schema_id(_tablet_schema->id());
        if (row_mode_partial_update) {
            builder.set_slot_descriptors(&_slot_pointers).set_partial_update_mode(PartialUpdateMode::ROW_MODE);
        }
        ASSIGN_OR_ABORT(auto delta_writer, builder.build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, ++version, txn_id).status());
    };

    // Base rowset: the segment every later partial update must read the untouched c2 from.
    write_and_publish(chunk_full, /*row_mode_partial_update=*/false);
    ASSIGN_OR_ABORT(auto base_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_EQ(1, base_metadata->rowsets_size());
    ASSERT_EQ(1, base_metadata->rowsets(0).segment_metas_size());
    const auto base_segment_key =
            _tablet_mgr->segment_location(tablet_id, base_metadata->rowsets(0).segment_metas(0).filename());

    // Switched off, publish opens the base segment statically and leaves the metacache untouched.
    _tablet_mgr->prune_metacache();
    config::lake_pk_partial_update_use_segment_cache = false;
    write_and_publish(chunk_range0, /*row_mode_partial_update=*/true);
    EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_segment(MetacacheKey::TEST_from_string(base_segment_key)));

    // Switched on, the first publish after a prune populates the cache ...
    _tablet_mgr->prune_metacache();
    config::lake_pk_partial_update_use_segment_cache = true;
    write_and_publish(chunk_range1, /*row_mode_partial_update=*/true);
    auto cached_segment = _tablet_mgr->metacache()->lookup_segment(MetacacheKey::TEST_from_string(base_segment_key));
    ASSERT_NE(nullptr, cached_segment);

    // ... and the next publish reuses that very object rather than parsing the footer again.
    write_and_publish(chunk_range2, /*row_mode_partial_update=*/true);
    auto cached_segment_again =
            _tablet_mgr->metacache()->lookup_segment(MetacacheKey::TEST_from_string(base_segment_key));
    EXPECT_EQ(cached_segment.get(), cached_segment_again.get());

    // The row count catches a cached Segment carrying the wrong id: the delvec lookup key a query
    // builds from it would miss, the superseded base rows would stay visible, and every key would come
    // back twice. c1 was updated by every partial update; c2 was only ever written by the base rowset
    // and has to survive the trip through the cached segment.
    EXPECT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return c0 * 5 == c1 && c0 * 4 == c2; }));
}

TEST_P(LakePartialUpdateTest, test_row_mode_partial_update_preserves_pinned_schema_after_drop) {
    if (GetParam().partial_update_mode != PartialUpdateMode::ROW_MODE) {
        GTEST_SKIP() << "Only row mode reads base segments through UpdateManager::get_column_values";
    }
    check_segment_cache_after_drop(/*condition_update=*/false, /*legacy_schema_change=*/false);
}

TEST_P(LakePartialUpdateTest, test_condition_update_preserves_pinned_schema_after_drop) {
    if (GetParam().partial_update_mode != PartialUpdateMode::ROW_MODE) {
        GTEST_SKIP() << "Exercise condition-only row publish independently of column update mode";
    }
    check_segment_cache_after_drop(/*condition_update=*/true, /*legacy_schema_change=*/false);
}

TEST_P(LakePartialUpdateTest, test_row_mode_partial_update_preserves_old_schema_without_pin) {
    if (GetParam().partial_update_mode != PartialUpdateMode::ROW_MODE) {
        GTEST_SKIP() << "Only row mode reads base segments through UpdateManager::get_column_values";
    }
    check_segment_cache_after_drop(/*condition_update=*/false, /*legacy_schema_change=*/true);
}

// A publish reads every base segment holding a row it updates. Once that set exceeds the metacache,
// inserting all of them evicts as fast as it fills -- the hit rate stays at zero while every insert
// still pays eviction and memory accounting, and the tablet metadata and schemas sharing the cache get
// flushed out with it. Measured on a cluster at 2.2x slower than not caching at all, so publish stops
// inserting once its own working set no longer fits.
//
// The decision has to hold for the *first* segment a call reads, not just later ones. An estimate
// sampled from an opened Segment can only be read back after that segment is already cached, so the
// first segment of every call would bypass the gate -- and under a key-sorted load, where a source
// segment's keys land in one base segment, that first segment is the only one there is and the gate
// would never apply. Hence the size is derived from the column count instead, and hence this test
// asserts that a full cache rejects every segment including the first.
//
// Two mechanics this test has to get right, both learned the hard way:
//   - It observes the decision through a sync point, not the resulting cache contents. An undersized
//     cache drops oversized inserts by itself, so "the segment is not cached" holds with or without
//     the gate and would make the test unable to fail.
//   - The measurements need independent base segments. A partial update rewrites every row it
//     touches into one new segment, so repeating a measurement over the same keys would leave the
//     later measurement with a single base segment to read.
TEST_P(LakePartialUpdateTest, test_row_mode_partial_update_respects_segment_and_working_set_cache_limits) {
    if (GetParam().partial_update_mode != PartialUpdateMode::ROW_MODE) {
        GTEST_SKIP() << "Only row mode reads base segments through UpdateManager::get_column_values";
    }

    // TestBase constructs its TabletManager with this segment metadata cache capacity.
    constexpr int64_t kDefaultMetacacheLimit = 1024 * 1024;
    constexpr int kRanges = 6;
    constexpr int kRangeSize = kChunkSize / kRanges;
    static_assert(kChunkSize % kRanges == 0);
    constexpr int kThirdKeys = kChunkSize / 3;
    static_assert(kChunkSize % 3 == 0);

    const bool saved_use_segment_cache = config::lake_pk_partial_update_use_segment_cache;
    std::vector<bool> fill_decisions;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp restore([&]() {
        config::lake_pk_partial_update_use_segment_cache = saved_use_segment_cache;
        _tablet_mgr->metacache()->update_segment_metadata_capacity(kDefaultMetacacheLimit);
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("UpdateManager::get_column_values:fill_meta_cache",
                                          [&](void* arg) { fill_decisions.push_back(*static_cast<bool*>(arg)); });
    config::lake_pk_partial_update_use_segment_cache = true;

    const auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;

    auto write_and_publish = [&](const Chunk& chunk, bool row_mode_partial_update) {
        std::vector<uint32_t> indexes(chunk.num_rows());
        std::iota(indexes.begin(), indexes.end(), 0);
        const auto txn_id = next_id();
        DeltaWriterBuilder builder;
        builder.set_tablet_manager(_tablet_mgr.get())
                .set_tablet_id(tablet_id)
                .set_txn_id(txn_id)
                .set_partition_id(_partition_id)
                .set_mem_tracker(_mem_tracker.get())
                .set_schema_id(_tablet_schema->id());
        if (row_mode_partial_update) {
            builder.set_slot_descriptors(&_slot_pointers).set_partial_update_mode(PartialUpdateMode::ROW_MODE);
        }
        ASSIGN_OR_ABORT(auto delta_writer, builder.build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, ++version, txn_id).status());
    };

    for (int range = 0; range < kRanges; ++range) {
        write_and_publish(generate_data(kRangeSize, range, false, 3), /*row_mode_partial_update=*/false);
    }
    ASSIGN_OR_ABORT(auto base_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_EQ(kRanges, base_metadata->rowsets_size());

    // Room to spare: every base segment this publish reads is cached.
    fill_decisions.clear();
    write_and_publish(generate_data(kThirdKeys, 0, true, 5), /*row_mode_partial_update=*/true);
    ASSERT_EQ(kRanges / 3, fill_decisions.size()) << "expected one decision per base segment read";
    EXPECT_TRUE(std::all_of(fill_decisions.begin(), fill_decisions.end(), [](bool v) { return v; }));

    // The whole working set fits in 64 KiB, but each three-column segment is estimated at 3 KiB
    // while a shard gets only 2 KiB. An aggregate-only gate incorrectly enables caching here.
    constexpr int64_t kSmallMetacacheLimit = 64 * 1024;
    ASSERT_LT(base_metadata->rowsets_size() * _tablet_schema->num_columns() * 1024, kSmallMetacacheLimit);
    _tablet_mgr->metacache()->update_segment_metadata_capacity(kSmallMetacacheLimit);
    fill_decisions.clear();
    write_and_publish(generate_data(kThirdKeys, 1, true, 5), /*row_mode_partial_update=*/true);
    ASSERT_EQ(kRanges / 3, fill_decisions.size()) << "expected one decision per base segment read";
    EXPECT_TRUE(std::none_of(fill_decisions.begin(), fill_decisions.end(), [](bool v) { return v; }))
            << "a segment larger than its cache shard must use the static-open fallback";

    // No room: every segment is skipped, the first one included -- nothing has to be cached before
    // the gate can decide.
    _tablet_mgr->metacache()->update_segment_metadata_capacity(0);
    fill_decisions.clear();
    write_and_publish(generate_data(kThirdKeys, 2, true, 5), /*row_mode_partial_update=*/true);
    ASSERT_EQ(kRanges / 3, fill_decisions.size()) << "expected one decision per base segment read";
    EXPECT_TRUE(std::none_of(fill_decisions.begin(), fill_decisions.end(), [](bool v) { return v; }));

    _tablet_mgr->metacache()->update_segment_metadata_capacity(kDefaultMetacacheLimit);
    EXPECT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return c0 * 5 == c1 && c0 * 4 == c2; }));
}

INSTANTIATE_TEST_SUITE_P(LakePartialUpdateTest, LakePartialUpdateTest,
                         ::testing::Values(PrimaryKeyParam{true, PersistentIndexTypePB::CLOUD_NATIVE},
                                           PrimaryKeyParam{
                                                   .enable_persistent_index = true,
                                                   .persistent_index_type = PersistentIndexTypePB::CLOUD_NATIVE,
                                                   .partial_update_mode = PartialUpdateMode::COLUMN_UPDATE_MODE}));

class LakeNestedSegmentCacheTest : public LakePartialUpdateTestBase, public testing::WithParamInterface<const char*> {
public:
    LakeNestedSegmentCacheTest() : LakePartialUpdateTestBase("test_lake_nested_segment_cache") {}
};

TEST_P(LakeNestedSegmentCacheTest, get_column_values_bypasses_complex_readers) {
    constexpr int kFields = 64;
    constexpr int64_t kCacheCapacity = 128 * 1024;
    const std::string type = GetParam();
    auto metadata = std::make_shared<TabletMetadata>(*_tablet_metadata);
    auto* schema_pb = metadata->mutable_schema();
    schema_pb->set_id(next_id());
    auto* complex = schema_pb->mutable_column(2);
    complex->set_type(type);
    complex->clear_default_value();
    ColumnPB nested_struct;
    nested_struct.set_unique_id(next_id());
    nested_struct.set_name("element");
    nested_struct.set_type("STRUCT");
    nested_struct.set_is_nullable(true);
    for (int field = 0; field < kFields; ++field) {
        auto* child = nested_struct.add_children_columns();
        child->set_unique_id(next_id());
        child->set_name(fmt::format("f{}", field));
        child->set_type("INT");
        child->set_is_nullable(true);
    }
    if (type == "STRUCT") {
        complex->mutable_children_columns()->CopyFrom(nested_struct.children_columns());
    } else if (type == "ARRAY") {
        complex->add_children_columns()->CopyFrom(nested_struct);
    } else if (type == "MAP") {
        auto* key = complex->add_children_columns();
        key->set_unique_id(next_id());
        key->set_name("key");
        key->set_type("INT");
        key->set_is_nullable(true);
        complex->add_children_columns()->CopyFrom(nested_struct);
    }
    const TabletSchemaPtr tablet_schema = TabletSchema::create(*schema_pb);
    auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema), kChunkSize);
    std::vector<JsonValue> json_values;
    json_values.reserve(kChunkSize);
    for (int row = 0; row < kChunkSize; ++row) {
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(row));
        chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(100 + row));
        DatumStruct fields;
        std::string json = "{";
        for (int field = 0; field < kFields; ++field) {
            fields.emplace_back(row * 100 + field);
            if (field != 0) json += ",";
            json += fmt::format("\"f{}\":{}", field, row * 100 + field);
        }
        json += "}";
        auto* values = chunk->get_column_raw_ptr_by_index(2);
        if (type == "JSON") {
            ASSIGN_OR_ABORT(auto value, JsonValue::parse(json));
            json_values.emplace_back(std::move(value));
            values->append_datum(Datum(&json_values.back()));
        } else if (type == "ARRAY") {
            values->append_datum(DatumArray{Datum(fields)});
        } else if (type == "MAP") {
            values->append_datum(DatumMap{{int32_t{1}, Datum(fields)}});
        } else {
            values->append_datum(fields);
        }
    }

    const auto tablet_id = metadata->id();
    const auto filename = fmt::format("nested_cache_{}.dat", next_id());
    FileInfo file_info{.path = _tablet_mgr->segment_location(tablet_id, filename)};
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(file_info.path));
    ASSIGN_OR_ABORT(auto file, fs->new_writable_file(file_info.path));
    SegmentWriterOptions writer_options;
    writer_options.flat_json_config = std::make_shared<FlatJsonConfig>(true, 0.5, 0.9, kFields);
    SegmentWriter writer(std::move(file), 0, tablet_schema, writer_options);
    ASSERT_OK(writer.init());
    ASSERT_OK(writer.append_chunk(*chunk));
    uint64_t file_size = 0, index_size = 0, footer_position = 0;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));
    file_info.size = file_size;
    ASSIGN_OR_ABORT(auto probe, Segment::open(fs, file_info, 0, tablet_schema));
    auto* complex_reader = probe->column_with_uid(complex->unique_id());
    ASSERT_NE(nullptr, complex_reader);
    ASSERT_NE(nullptr, complex_reader->sub_readers());
    if (type == "JSON") {
        ASSERT_TRUE(complex_reader->is_flat_json());
    }
    // The old three-top-level-column estimate admits the entry, although its real footer readers
    // cannot fit in a shard. Opening the probe privately must not seed the segment cache.
    ASSERT_LE(tablet_schema->num_columns() * 1024, kCacheCapacity / kNumShards);
    ASSERT_GT(probe->mem_usage(), kCacheCapacity / kNumShards);
    ASSERT_EQ(nullptr, _tablet_mgr->metacache()->lookup_segment(MetacacheKey::TEST_from_string(file_info.cache_key())));
    auto* rowset = metadata->add_rowsets();
    rowset->set_id(1);
    rowset->set_num_rows(kChunkSize);
    auto* segment_meta = rowset->add_segment_metas();
    segment_meta->set_filename(filename);
    segment_meta->set_size(file_size);
    RssidFileInfoContainer container;
    container.add_rssid_to_file(*metadata);
    Tablet tablet(_tablet_mgr.get(), tablet_id);
    const TabletMetadataPtr read_metadata = metadata;
    const TxnLogPB_OpWrite op_write;
    const RowsetUpdateStateParams params{op_write, tablet_schema, read_metadata, &tablet, container};
    std::vector<uint32_t> rowids(kChunkSize);
    std::iota(rowids.begin(), rowids.end(), 0);
    const std::map<uint32_t, std::vector<uint32_t>> rowids_by_rssid{{1, rowids}};

    const bool saved_use_segment_cache = config::lake_pk_partial_update_use_segment_cache;
    DeferOp restore([&]() {
        config::lake_pk_partial_update_use_segment_cache = saved_use_segment_cache;
        _tablet_mgr->metacache()->update_segment_metadata_capacity(1024 * 1024);
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });
    config::lake_pk_partial_update_use_segment_cache = true;
    _tablet_mgr->metacache()->update_segment_metadata_capacity(kCacheCapacity);
    std::vector<bool> decisions;
    SyncPoint::GetInstance()->SetCallBack("UpdateManager::get_column_values:fill_meta_cache",
                                          [&](void* arg) { decisions.push_back(*static_cast<bool*>(arg)); });
    SyncPoint::GetInstance()->EnableProcessing();
    // A scalar-only projection still opens all readers in the construction schema. The second
    // request also verifies that the static path preserves the complex values themselves.
    for (const auto& projection : {std::vector<uint32_t>{1}, std::vector<uint32_t>{1, 2}}) {
        decisions.clear();
        MutableColumns values;
        for (auto column_id : projection) {
            values.emplace_back(chunk->get_column_by_index(column_id)->clone_empty());
        }
        ASSERT_OK(_primary_key_mgr->get_column_values(params, projection, false, rowids_by_rssid, &values));
        ASSERT_EQ(1, decisions.size());
        EXPECT_FALSE(decisions.front()) << "bypass must be decided before the first cache insertion";
        for (size_t column = 0; column < projection.size(); ++column) {
            ASSERT_EQ(kChunkSize, values[column]->size());
            for (int row = 0; row < kChunkSize; ++row) {
                EXPECT_EQ(1, values[column]->equals(row, *chunk->get_column_by_index(projection[column]), row));
            }
        }
    }
}

INSTANTIATE_TEST_SUITE_P(ComplexTypes, LakeNestedSegmentCacheTest, ::testing::Values("STRUCT", "JSON", "ARRAY", "MAP"),
                         [](const testing::TestParamInfo<const char*>& info) { return std::string(info.param); });

// c2 is a STRUCT column that gains or loses a field after the base rowset was written, so its sub-columns are at
// other positions in the base segment than in the schema of the partial update that follows.
class LakeStructFieldPartialUpdateTest : public LakePartialUpdateTestBase,
                                         public testing::WithParamInterface<std::tuple<PartialUpdateMode, bool>> {
public:
    LakeStructFieldPartialUpdateTest() : LakePartialUpdateTestBase("test_lake_struct_field_partial_update") {
        _tablet_metadata->set_enable_persistent_index(true);
        _tablet_metadata->set_persistent_index_type(PersistentIndexTypePB::CLOUD_NATIVE);
        auto* c2 = _tablet_metadata->mutable_schema()->mutable_column(2);
        c2->set_type("STRUCT");
        c2->clear_default_value();
        // The fields that CREATE TABLE declares have no id of their own, only the ones that ADD FIELD adds do.
        add_field(c2, "a", -1);
        add_field(c2, "b", -1);
        add_field(c2, "c", -1);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    }

protected:
    static void add_field(ColumnPB* column, const std::string& name, int32_t unique_id) {
        auto* field = column->add_children_columns();
        field->set_unique_id(unique_id);
        field->set_name(name);
        field->set_type("INT");
        field->set_is_nullable(true);
    }

    // The value of |field| of c2 in the row of |key|. c1 has the value of field "a".
    static int32_t value_of(int32_t key, std::string_view field) { return key * 10 + (field[0] - 'a'); }

    // Writes columns c0 and |value_columns| of the rows with keys [1, num_rows] and publishes them as |version|. The
    // values are the ones of value_of() times |factor|.
    void write_and_publish(const TabletSchemaCSPtr& tablet_schema, const std::vector<uint32_t>& value_columns,
                           int num_rows, int factor, PartialUpdateMode mode, int64_t version) {
        std::vector<uint32_t> column_ids{0};
        column_ids.insert(column_ids.end(), value_columns.begin(), value_columns.end());
        auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema, column_ids), num_rows);
        std::vector<SlotDescriptor> slots;
        for (size_t i = 0; i < column_ids.size(); ++i) {
            const auto& column = tablet_schema->column(column_ids[i]);
            TypeDescriptor type = TYPE_INT_DESC;
            if (column.type() == TYPE_STRUCT) {
                std::vector<std::string> names;
                for (int j = 0; j < column.subcolumn_count(); ++j) {
                    names.emplace_back(column.subcolumn(j).name());
                }
                type = TypeDescriptor::create_struct_type(names,
                                                          std::vector<TypeDescriptor>(names.size(), TYPE_INT_DESC));
            }
            slots.emplace_back(i, std::string(column.name()), type);
            chunk->set_slot_id_to_index(i, i);
            auto* values = chunk->get_column_raw_ptr_by_index(i);
            for (int key = 1; key <= num_rows; ++key) {
                if (column.type() == TYPE_STRUCT) {
                    DatumStruct fields;
                    for (const auto& name : type.field_names) {
                        fields.emplace_back(value_of(key, name) * factor);
                    }
                    values->append_datum(fields);
                } else {
                    values->append_datum(Datum(column.is_key() ? key : value_of(key, "a") * factor));
                }
            }
        }
        std::vector<SlotDescriptor*> slot_pointers;
        for (auto& slot : slots) {
            slot_pointers.emplace_back(&slot);
        }
        std::vector<uint32_t> indexes(num_rows);
        std::iota(indexes.begin(), indexes.end(), 0);
        const auto tablet_id = _tablet_metadata->id();
        const auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, DeltaWriterBuilder()
                                             .set_tablet_manager(_tablet_mgr.get())
                                             .set_tablet_id(tablet_id)
                                             .set_txn_id(txn_id)
                                             .set_partition_id(_partition_id)
                                             .set_mem_tracker(_mem_tracker.get())
                                             .set_schema_id(tablet_schema->id())
                                             .set_slot_descriptors(&slot_pointers)
                                             .set_partial_update_mode(mode)
                                             .build());
        ASSERT_OK(writer->open());
        ASSERT_OK(writer->write(*chunk, indexes.data(), indexes.size()));
        ASSERT_OK(writer->finish_with_txnlog());
        writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version, txn_id).status());
    }
};

TEST_P(LakeStructFieldPartialUpdateTest, publish_reads_segment_written_before_field_change) {
    const auto mode = std::get<0>(GetParam());
    const bool is_add_field = std::get<1>(GetParam());
    const auto tablet_id = _tablet_metadata->id();
    ASSERT_NO_FATAL_FAILURE(
            write_and_publish(_tablet_schema, {1, 2}, kChunkSize, /*factor=*/1, PartialUpdateMode::ROW_MODE, 2));

    TabletSchemaPB new_schema_pb = _tablet_metadata->schema();
    new_schema_pb.set_id(next_id());
    new_schema_pb.set_schema_version(new_schema_pb.schema_version() + 1);
    if (is_add_field) {
        add_field(new_schema_pb.mutable_column(2), "d", next_id());
    } else {
        new_schema_pb.mutable_column(2)->mutable_children_columns()->DeleteSubrange(/*start=*/1, /*num=*/1);
    }
    ASSERT_OK(_tablet_mgr->create_schema_file(tablet_id, new_schema_pb));
    const TabletSchemaCSPtr new_schema = TabletSchema::create(new_schema_pb);

    // The update sets the column that makes its publish read the old values of c2: row mode reads the columns that the
    // update does not set, for the rows it updates, and column mode the columns it sets, for the rows it leaves alone.
    const uint32_t updated_column = mode == PartialUpdateMode::ROW_MODE ? 1 : 2;
    const int updated_rows = kChunkSize / 2;
    ASSERT_NO_FATAL_FAILURE(write_and_publish(new_schema, {updated_column}, updated_rows, /*factor=*/-1, mode, 3));

    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    ASSERT_EQ(new_schema->id(), metadata->schema().id());
    ASSERT_EQ(_tablet_schema->id(), metadata->rowset_to_schema().at(metadata->rowsets(0).id()));
    const auto read_schema = ChunkHelper::convert_schema(new_schema);
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, read_schema);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(TabletReaderParams()));
    auto chunk = ChunkFactory::new_chunk(read_schema, kChunkSize);
    int rows = 0;
    while (true) {
        const auto status = reader->get_next(chunk.get());
        if (status.is_end_of_file()) {
            break;
        }
        ASSERT_OK(status);
        for (size_t row = 0; row < chunk->num_rows(); ++row, ++rows) {
            const auto key = chunk->get_column_by_index(0)->get(row).get_int32();
            const auto factor_of = [&](uint32_t column) {
                return column == updated_column && key <= updated_rows ? -1 : 1;
            };
            EXPECT_EQ(value_of(key, "a") * factor_of(1), chunk->get_column_by_index(1)->get(row).get_int32());
            const auto fields = chunk->get_column_by_index(2)->get(row).get_struct();
            ASSERT_EQ(new_schema->column(2).subcolumn_count(), fields.size());
            for (size_t i = 0; i < fields.size(); ++i) {
                const auto name = new_schema->column(2).subcolumn(i).name();
                if (name == "d" && factor_of(2) == 1) {
                    EXPECT_TRUE(fields[i].is_null()) << "key " << key;
                } else {
                    ASSERT_FALSE(fields[i].is_null()) << "key " << key << " field " << name;
                    EXPECT_EQ(value_of(key, name) * factor_of(2), fields[i].get_int32())
                            << "key " << key << " field " << name;
                }
            }
        }
        chunk->reset();
    }
    EXPECT_EQ(kChunkSize, rows);
    reader->close();
}

INSTANTIATE_TEST_SUITE_P(LakeStructFieldPartialUpdateTest, LakeStructFieldPartialUpdateTest,
                         ::testing::Combine(::testing::Values(PartialUpdateMode::ROW_MODE,
                                                              PartialUpdateMode::COLUMN_UPDATE_MODE),
                                            ::testing::Bool()),
                         [](const testing::TestParamInfo<std::tuple<PartialUpdateMode, bool>>& info) {
                             return std::string(std::get<0>(info.param) == PartialUpdateMode::ROW_MODE ? "row"
                                                                                                       : "column") +
                                    (std::get<1>(info.param) ? "_mode_add_field" : "_mode_drop_field");
                         });

class LakeZstdSegmentCacheTest : public LakePartialUpdateTestBase {
public:
    LakeZstdSegmentCacheTest() : LakePartialUpdateTestBase("test_lake_zstd_segment_cache") {}
};

TEST_F(LakeZstdSegmentCacheTest, get_column_values_bypasses_persisted_compression_dictionary) {
    constexpr int kRows = 400;
    constexpr int64_t kCacheCapacity = 128 * 1024;
    const bool saved_use_segment_cache = config::lake_pk_partial_update_use_segment_cache;
    const bool saved_write_dictionary = config::enable_zstd_compression_dict;
    DeferOp restore([&]() {
        config::lake_pk_partial_update_use_segment_cache = saved_use_segment_cache;
        config::enable_zstd_compression_dict = saved_write_dictionary;
        _tablet_mgr->metacache()->update_segment_metadata_capacity(1024 * 1024);
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });
    config::lake_pk_partial_update_use_segment_cache = true;
    config::enable_zstd_compression_dict = true;

    auto metadata = std::make_shared<TabletMetadata>(*_tablet_metadata);
    auto* schema_pb = metadata->mutable_schema();
    schema_pb->set_id(next_id());
    auto* dictionary_column = schema_pb->mutable_column(2);
    dictionary_column->set_type("VARCHAR");
    dictionary_column->set_length(65535);
    dictionary_column->clear_default_value();
    dictionary_column->set_use_zstd_compression(true);
    dictionary_column->set_zstd_compression_page_size(4096);
    const TabletSchemaPtr tablet_schema = TabletSchema::create(*schema_pb);
    auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema), kRows);
    // Each distinct value exceeds one data page. A plain page cannot exploit the common random
    // prefix, whereas a dictionary sampled from the first value can. This keeps a real dictionary
    // under the normal writer's gain threshold, without forcing retention through test options.
    uint64_t random_state = 12345678901234567ULL;
    auto next_char = [&]() {
        random_state ^= random_state << 13;
        random_state ^= random_state >> 7;
        random_state ^= random_state << 17;
        return static_cast<char>('a' + (random_state % 26));
    };
    std::string prefix(5000, ' ');
    std::generate(prefix.begin(), prefix.end(), next_char);
    for (int row = 0; row < kRows; ++row) {
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(row));
        chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(100 + row));
        std::string value = prefix;
        for (int byte = 0; byte < 1200; ++byte) {
            value.push_back(next_char());
        }
        chunk->get_column_raw_ptr_by_index(2)->append_datum(Datum(Slice(value)));
    }

    const auto tablet_id = metadata->id();
    const auto filename = fmt::format("zstd_cache_{}.dat", next_id());
    FileInfo file_info{.path = _tablet_mgr->segment_location(tablet_id, filename)};
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(file_info.path));
    ASSIGN_OR_ABORT(auto file, fs->new_writable_file(file_info.path));
    SegmentWriter writer(std::move(file), 0, tablet_schema, SegmentWriterOptions{});
    ASSERT_OK(writer.init());
    ASSERT_OK(writer.append_chunk(*chunk));
    uint64_t file_size = 0, index_size = 0, footer_position = 0;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));
    file_info.size = file_size;
    ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(file_info.path));
    SegmentFooterPB footer;
    ASSERT_OK(Segment::parse_segment_footer(read_file.get(), &footer, nullptr, nullptr).status());
    ASSERT_EQ(3, footer.columns_size());
    ASSERT_TRUE(footer.columns(2).has_zstd_compression_dict_page());
    ASSERT_GT(footer.columns(2).zstd_compression_dict_page().size(), 0);
    RecordProperty("persisted_dictionary_page_bytes", footer.columns(2).zstd_compression_dict_page().size());

    std::vector<uint32_t> rowids(kRows);
    std::iota(rowids.begin(), rowids.end(), 0);
    {
        ASSIGN_OR_ABORT(auto probe, Segment::open(fs, file_info, 0, tablet_schema));
        const auto* reader = probe->column_with_uid(dictionary_column->unique_id());
        ASSERT_NE(nullptr, reader);
        ASSERT_TRUE(reader->has_zstd_compression_dict());
        ASSIGN_OR_ABORT(auto iter, probe->new_column_iterator(tablet_schema->column(2), nullptr));
        OlapReaderStatistics stats;
        ColumnIteratorOptions options;
        options.stats = &stats;
        options.read_file = read_file.get();
        ASSERT_OK(iter->init(options));
        const auto before_dictionary_load = probe->mem_usage();
        auto values = chunk->get_column_by_index(2)->clone_empty();
        ASSERT_OK(iter->fetch_values_by_rowid(rowids.data(), rowids.size(), values.get()));
        ASSERT_EQ(kRows, values->size());
        // The old top-level-column estimate admits this segment, although loading its persisted
        // dictionary alone adds more than a shard's entire budget and makes it evict itself.
        ASSERT_LE(tablet_schema->num_columns() * 1024, kCacheCapacity / kNumShards);
        const auto dictionary_bytes = probe->mem_usage() - before_dictionary_load;
        RecordProperty("loaded_dictionary_bytes", static_cast<int>(dictionary_bytes));
        RecordProperty("cache_shard_bytes", static_cast<int>(kCacheCapacity / kNumShards));
        ASSERT_GT(dictionary_bytes, kCacheCapacity / kNumShards);
    }
    ASSERT_EQ(nullptr, _tablet_mgr->metacache()->lookup_segment(MetacacheKey::TEST_from_string(file_info.cache_key())));
    auto* rowset = metadata->add_rowsets();
    rowset->set_id(1);
    rowset->set_num_rows(kRows);
    auto* segment_meta = rowset->add_segment_metas();
    segment_meta->set_filename(filename);
    segment_meta->set_size(file_size);
    RssidFileInfoContainer container;
    container.add_rssid_to_file(*metadata);
    Tablet tablet(_tablet_mgr.get(), tablet_id);
    const TabletMetadataPtr read_metadata = metadata;
    const TxnLogPB_OpWrite op_write;
    const RowsetUpdateStateParams params{op_write, tablet_schema, read_metadata, &tablet, container};
    const std::map<uint32_t, std::vector<uint32_t>> rowids_by_rssid{{1, rowids}};
    _tablet_mgr->metacache()->update_segment_metadata_capacity(kCacheCapacity);
    std::vector<bool> decisions;
    SyncPoint::GetInstance()->SetCallBack("UpdateManager::get_column_values:fill_meta_cache",
                                          [&](void* arg) { decisions.push_back(*static_cast<bool*>(arg)); });
    SyncPoint::GetInstance()->EnableProcessing();
    // Disabling new dictionary writes cannot remove dictionaries from existing files. Check both
    // switch values and a scalar-only projection: the bypass belongs to the construction schema.
    for (bool write_dictionary : {true, false}) {
        config::enable_zstd_compression_dict = write_dictionary;
        for (const auto& projection : {std::vector<uint32_t>{1}, std::vector<uint32_t>{1, 2}}) {
            decisions.clear();
            MutableColumns values;
            for (auto column_id : projection) {
                values.emplace_back(chunk->get_column_by_index(column_id)->clone_empty());
            }
            ASSERT_OK(_primary_key_mgr->get_column_values(params, projection, false, rowids_by_rssid, &values));
            ASSERT_EQ(1, decisions.size());
            EXPECT_FALSE(decisions.front()) << "bypass must be decided before the first cache insertion";
            for (size_t column = 0; column < projection.size(); ++column) {
                ASSERT_EQ(kRows, values[column]->size());
                for (int row = 0; row < kRows; ++row) {
                    EXPECT_EQ(1, values[column]->equals(row, *chunk->get_column_by_index(projection[column]), row));
                }
            }
        }
    }
}
>>>>>>> 4a0ffd9 ([BugFix] Fix partial update publish after ADD FIELD or DROP FIELD on a STRUCT column in shared-data (#89332))

class LakeIncompleteSortKeyPartialUpdateTest : public TestBase {
public:
    LakeIncompleteSortKeyPartialUpdateTest() : TestBase(kTestDirectory) {
        _tablet_metadata = std::make_shared<TabletMetadata>();
        _tablet_metadata->set_id(next_id());
        _tablet_metadata->set_version(1);
        _tablet_metadata->set_next_rowset_id(1);
        //
        //  | column | type | KEY | NULL | SORTKEY |
        //  +--------+------+-----+------+---------+
        //  |   c0   |  INT | YES |  NO  |   NO    |
        //  |   c1   |  INT | NO  |  NO  |   YES   |
        //  |   c2   |  INT | NO  |  NO  |   YES   |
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
            c1->set_aggregation("REPLACE");
        }
        auto c2 = schema->add_column();
        {
            c2->set_unique_id(next_id());
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            c2->set_aggregation("REPLACE");
            //c2->set_default_value("10");
        }

        _slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
        _slots.emplace_back(1, "c1", TypeDescriptor{LogicalType::TYPE_INT});
        _slots.emplace_back(2, "__op", TypeDescriptor{LogicalType::TYPE_INT});
        _slot_pointers.emplace_back(&_slots[0]);
        _slot_pointers.emplace_back(&_slots[1]);
        _slot_pointers.emplace_back(&_slots[2]);

        _slot_cid_map.emplace(0, 0);
        _slot_cid_map.emplace(1, 1);
        _slot_cid_map.emplace(2, 2);

        schema->add_sort_key_idxes(1);
        schema->add_sort_key_idxes(2);
        _tablet_schema = TabletSchema::create(*schema);
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override {
        // check primary index cache's ref
        EXPECT_TRUE(_update_mgr->TEST_check_primary_index_cache_ref(_tablet_metadata->id(), 1));
        ExecEnv::GetInstance()->delete_file_thread_pool()->wait();
        remove_test_dir_or_die();
    }

    Chunk generate_data(int64_t chunk_size, int shift, int update_ratio) {
        std::vector<int> v0(chunk_size);
        std::vector<int> v1(chunk_size);
        std::vector<int> v2(chunk_size);
        for (int i = 0; i < chunk_size; i++) {
            v0[i] = i + shift * chunk_size;
        }
        auto rng = std::default_random_engine{};
        std::shuffle(v0.begin(), v0.end(), rng);
        for (int i = 0; i < chunk_size; i++) {
            v1[i] = v0[i] * update_ratio;
        }

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));

        return Chunk({std::move(c0), std::move(c1)}, _slot_cid_map);
    }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_incomplete_sort_key_partial_update";
    constexpr static const int kChunkSize = 12;

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    int64_t _partition_id = 4561;
    std::vector<SlotDescriptor> _slots;
    std::vector<SlotDescriptor*> _slot_pointers;
    Chunk::SlotHashMap _slot_cid_map;
};

TEST_F(LakeIncompleteSortKeyPartialUpdateTest, test_incomplete_sort_key) {
    auto chunk0 = generate_data(kChunkSize, 0, 3);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto tablet_id = _tablet_metadata->id();

    // incomplete sort key partial write.
    auto txn_id = next_id();
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(tablet_id)
                                               .set_txn_id(txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_slot_descriptors(&_slot_pointers)
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_ERROR(delta_writer->write(chunk0, indexes.data(), indexes.size()));
}

TEST_P(LakePartialUpdateTest, test_partial_update_retry_rewrite_check) {
    if (GetParam().enable_persistent_index) return;
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) return;
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 5);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 1);

    // partial update
    auto txn_id = next_id();
    {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }
    // retry publish again
    for (int i = 0; i < 5; i++) {
        TEST_ENABLE_ERROR_POINT("TabletManager::put_tablet_metadata",
                                Status::IOError("injected put tablet metadata error"));

        SyncPoint::GetInstance()->EnableProcessing();

        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::put_tablet_metadata");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        _tablet_mgr->prune_metacache();
        ASSERT_ERROR(publish_single_version(tablet_id, version + 1, txn_id));
        auto txn_log_st = _tablet_mgr->get_txn_log(tablet_id, txn_id);
        EXPECT_TRUE(txn_log_st.ok());
    }
    // success
    _tablet_mgr->prune_metacache();
    ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id));
    ASSERT_EQ(kChunkSize, check(version + 1, [](int c0, int c1, int c2) { return (c0 * 5 == c1) && (c0 * 4 == c2); }));
}

TEST_P(LakePartialUpdateTest, test_write_multi_segment_by_diff_val_mem_limit) {
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 5);
    auto chunk2 = generate_data(kChunkSize, 0, true, 6);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    // partial update, and make it generate two segment files in one rowset
    const int64_t old_size = config::write_buffer_size;
    config::write_buffer_size = 1;
    const int64_t old_limit = _update_mgr->update_state_mem_tracker()->limit();
    _update_mgr->update_state_mem_tracker()->set_limit(1);
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(GetParam().partial_update_mode)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(chunk2, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
            if (i == 0) {
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 2);
            } else {
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 3);
            }
        } else {
            EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 2);
        }
    }
    config::write_buffer_size = old_size;
    _update_mgr->update_state_mem_tracker()->set_limit(old_limit);
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 6 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    } else {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
        // check segment size in last metadata
        EXPECT_EQ(new_tablet_metadata->rowsets(5).segments_size(), 2);
    }
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

TEST_P(LakePartialUpdateTest, test_partial_update_retry_check_file_exist) {
    if (GetParam().enable_persistent_index) return;
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) return;
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 5);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 1);

    // partial update
    auto txn_id = next_id();
    {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }
    // retry because put meta fail
    for (int i = 0; i < 2; i++) {
        TEST_ENABLE_ERROR_POINT("TabletManager::put_tablet_metadata",
                                Status::IOError("injected put tablet metadata error"));

        SyncPoint::GetInstance()->EnableProcessing();

        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::put_tablet_metadata");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        _tablet_mgr->prune_metacache();
        ASSERT_ERROR(publish_single_version(tablet_id, version + 1, txn_id));
        auto txn_log_st = _tablet_mgr->get_txn_log(tablet_id, txn_id);
        EXPECT_TRUE(txn_log_st.ok());
    }
    // success
    _tablet_mgr->prune_metacache();
    ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id));
    ASSERT_EQ(kChunkSize, check(version + 1, [](int c0, int c1, int c2) { return (c0 * 5 == c1) && (c0 * 4 == c2); }));
}

TEST_P(LakePartialUpdateTest, test_max_buffer_rows) {
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        GTEST_SKIP() << "this case only for partial update row mode";
    }
    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 3);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    // partial update, and make it generate two segment files in one rowset
    // Caused by max buffer rows.

    SyncPoint::GetInstance()->SetCallBack("TabletManager::get_average_row_size_from_latest_metadata",
                                          [](void* arg) { *(int64_t*)arg = 1000000000; });
    SyncPoint::GetInstance()->EnableProcessing();

    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::get_average_row_size_from_latest_metadata");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(GetParam().partial_update_mode)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
        ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
            if (i == 0) {
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 2);
            } else {
                // move old .cols into orphan files.
                EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 3);
            }
        } else {
            EXPECT_EQ(new_tablet_metadata->orphan_files_size(), 2);
        }
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    } else {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
        // check segment size in last metadata
        EXPECT_EQ(new_tablet_metadata->rowsets(5).segments_size(), 2);
    }
    EXPECT_TRUE(_update_mgr->update_state_mem_tracker()->consumption() == 0);
    if (GetParam().enable_persistent_index && GetParam().persistent_index_type == PersistentIndexTypePB::LOCAL) {
        check_local_persistent_index_meta(tablet_id, version);
    }
}

namespace {
class SchemaModifier {
public:
    virtual ~SchemaModifier() = default;
    virtual void modify(TabletSchemaPB* schema) = 0;
};

using SchemaModifierPtr = std::shared_ptr<SchemaModifier>;

class SwapColumn : public SchemaModifier {
public:
    explicit SwapColumn(int pos1, int pos2) : _pos1(pos1), _pos2(pos2) {}

    void modify(TabletSchemaPB* schema) override {
        // swap column c2 and c1
        schema->mutable_column()->SwapElements(_pos1, _pos2);
    }

private:
    int _pos1;
    int _pos2;
};

class ModifyColumnType : public SchemaModifier {
public:
    explicit ModifyColumnType(int column_idx, std::string target_type)
            : _column_idx(column_idx), _target_type(std::move(target_type)) {}

    void modify(TabletSchemaPB* schema) override {
        schema->mutable_column(_column_idx)->set_type(_target_type);
        if (_target_type == "VARCHAR" || _target_type == "varchar") {
            // 100 is enough for tests
            schema->mutable_column(_column_idx)->set_length(100);
        }
    }

private:
    int _column_idx;
    std::string _target_type;
};

class AddColumn : public SchemaModifier {
public:
    explicit AddColumn(int pos, std::string type, bool nullable, std::string default_value)
            : _pos(pos), _type(std::move(type)), _nullable(nullable), _default_value(std::move(default_value)) {}

    void modify(TabletSchemaPB* schema) override {
        DCHECK_LE(_pos, schema->column_size());
        auto pos = schema->column_size();
        auto* c = schema->add_column();
        c->set_unique_id(next_id());
        c->set_name(fmt::format("c_{}", c->unique_id()));
        c->set_type(_type);
        c->set_is_key(false);
        c->set_is_nullable(_nullable);
        c->set_aggregation("REPLACE");
        c->set_default_value(_default_value);
        if (_type == "VARCHAR" || _type == "varchar") {
            c->set_length(100);
        }
        // Move the column to expected position
        while (pos != _pos) {
            schema->mutable_column()->SwapElements(pos, pos - 1);
            --pos;
        }
    }

private:
    int _pos;
    std::string _type;
    bool _nullable;
    std::string _default_value;
};

class DropColumn : public SchemaModifier {
public:
    explicit DropColumn(int col_idx) : _col_idx(col_idx) {}

    void modify(TabletSchemaPB* schema) override {
        auto iter = schema->mutable_column()->begin() + _col_idx;
        schema->mutable_column()->erase(iter);
    }

private:
    int _col_idx;
};

} // namespace

class LakePartialUpdateConcurrentSchemaEvolutionTest : public LakePartialUpdateTestBase,
                                                       public testing::WithParamInterface<SchemaModifierPtr> {
public:
    LakePartialUpdateConcurrentSchemaEvolutionTest() : LakePartialUpdateTestBase(kTestDirectory) {}

    constexpr static const char* const kTestDirectory = "test_lake_partial_update_concurrent_schema_evolution";

    static std::string as_string(LogicalType type, const Datum& datum) {
        auto type_info = get_type_info(type);
        return datum_to_string(type_info.get(), datum);
    }

    void verify_column(const TabletColumn& col, int64_t rowid, const Datum& datum) {
        if (col.name() == "c0") {
            EXPECT_EQ(rowid, datum.get_int32()) << "rowid=" << rowid << " column=" << col.name();
        } else if (col.name() == "c1") {
            auto expect = rowid * 3;
            //            ^^^^^^^^^^ Please refer the define and usage of `generate_data()`
            EXPECT_EQ(std::to_string(expect), as_string(col.type(), datum));
        } else if (col.name() == "c2") {
            auto expect = rowid * 4;
            //            ^^^^^^^^^^ Please refer the define and usage of `generate_data()`
            EXPECT_EQ(std::to_string(expect), as_string(col.type(), datum))
                    << "rowid=" << rowid << " column=" << col.name();
        } else if (col.default_value() == "NULL") {
            EXPECT_TRUE(datum.is_null()) << "rowid=" << rowid << " column=" << col.name() << " type=" << col.type()
                                         << " value=" << as_string(col.type(), datum);
        } else {
            EXPECT_EQ(col.default_value(), as_string(col.type(), datum))
                    << "rowid=" << rowid << " column=" << col.name();
        }
    }

    int64_t verify(int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        auto tablet_schema = TabletSchema::create(metadata->schema());
        auto schema = tablet_schema->schema();
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkHelper::new_chunk(*schema, 128);
        auto ret = int64_t{0};
        auto rowid = int64_t{0};
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            ret += chunk->num_rows();
            auto cols = chunk->columns();
            for (int i = 0; i < chunk->num_rows(); i++) {
                for (int j = 0, num_col = tablet_schema->num_columns(); j < num_col; j++) {
                    verify_column(tablet_schema->column(j), rowid, chunk->get(i).get(j));
                }
                rowid++;
            }
            chunk->reset();
        }
        return ret;
    }
};

TEST_P(LakePartialUpdateConcurrentSchemaEvolutionTest, test) {
    auto chunk0 = generate_data(kChunkSize, 0, false, 1);
    auto chunk1 = generate_data(kChunkSize, 0, true, 3);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    std::iota(indexes.begin(), indexes.end(), 0);

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // normal write
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    // partial update
    auto txn_id = next_id();
    {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }
    // Update tablet schema
    {
        ASSIGN_OR_ABORT(auto latest_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto new_metadata = std::make_shared<TabletMetadataPB>(*latest_metadata);
        auto schema = new_metadata->mutable_schema();
        auto modifier = GetParam();
        modifier->modify(schema);
        schema->set_id(next_id());
        schema->set_schema_version(schema->schema_version() + 1);
        new_metadata->set_version(version + 1);
        // Save new tablet metadata and schema file
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(new_metadata));
        ASSERT_OK(_tablet_mgr->create_schema_file(tablet_id, *schema));
        version++;
    }
    // Publish version for partial update
    {
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, verify(version));
}
// clang-format off
INSTANTIATE_TEST_SUITE_P(LakePartialUpdateConcurrentSchemaEvolutionTest,
                         LakePartialUpdateConcurrentSchemaEvolutionTest,
                         ::testing::Values(std::make_shared<SwapColumn>(1, 2),
                                           std::make_shared<AddColumn>(1, "BIGINT", true, "NULL"),
                                           std::make_shared<AddColumn>(1, "BIGINT", true, "-100"),
                                           std::make_shared<AddColumn>(1, "BIGINT", false, "-100"),
                                           std::make_shared<AddColumn>(1, "VARCHAR", true, "xyz"),
                                           std::make_shared<AddColumn>(1, "VARCHAR", false, "yyyy"),
                                           std::make_shared<AddColumn>(2, "BIGINT", true, "NULL"),
                                           std::make_shared<AddColumn>(2, "BIGINT", true, "1000"),
                                           std::make_shared<AddColumn>(2, "VARCHAR", true, "abc"),
                                           std::make_shared<AddColumn>(3, "BIGINT", true, "123"),
                                           std::make_shared<AddColumn>(3, "VARCHAR", true, "hello"),
                                           std::make_shared<AddColumn>(3, "VARCHAR", false, "world"),
                                           std::make_shared<DropColumn>(1),
                                           std::make_shared<DropColumn>(2),
                                           std::make_shared<ModifyColumnType>(1, "BIGINT"),
                                           std::make_shared<ModifyColumnType>(1, "DOUBLE"),
                                           std::make_shared<ModifyColumnType>(1, "VARCHAR"),
                                           std::make_shared<ModifyColumnType>(2, "BIGINT"),
                                           std::make_shared<ModifyColumnType>(2, "DOUBLE"),
                                           std::make_shared<ModifyColumnType>(2, "VARCHAR")
                         ));
// clang-format on

} // namespace starrocks::lake

namespace starrocks::lake {

class LakeColumnUpsertModeTest : public LakePartialUpdateTestBase {
public:
    LakeColumnUpsertModeTest() : LakePartialUpdateTestBase(kTestDirectory) {}

    void SetUp() override {
        LakePartialUpdateTestBase::SetUp();
        // Seed encryption keys for tests that enable TDE (no FE in UT environment)
        // Only add keys if they don't already exist to avoid conflicts with other tests
        if (KeyCache::instance().get_key("0000000000000000") == nullptr) {
            EncryptionKeyPB pb;
            pb.set_id(EncryptionKey::DEFAULT_MASTER_KYE_ID);
            pb.set_type(EncryptionKeyTypePB::NORMAL_KEY);
            pb.set_algorithm(EncryptionAlgorithmPB::AES_128);
            pb.set_plain_key("0000000000000000");
            std::unique_ptr<EncryptionKey> root_encryption_key = EncryptionKey::create_from_pb(pb).value();
            auto val_st = root_encryption_key->generate_key();
            ASSERT_TRUE(val_st.ok());
            std::unique_ptr<EncryptionKey> encryption_key = std::move(val_st.value());
            encryption_key->set_id(2);
            KeyCache::instance().add_key(root_encryption_key);
            KeyCache::instance().add_key(encryption_key);
        }
    }

    constexpr static const char* const kTestDirectory = "test_lake_column_upsert_mode";
};

// Only keep the encryption-related test for backport compatibility.
// Other LakeColumnUpsertModeTest tests depend on new-main2 features
// (failpoints, schema service, etc.) and are not compatible with branch-4.0/4.0.8.

TEST_F(LakeColumnUpsertModeTest, partial_update_reads_encrypted_dcg_segments) {
    auto chunk_full = generate_data(kChunkSize, 0, false, 3);
    auto chunk_partial = generate_data(kChunkSize, 0, true, 7);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

    const bool old_enable_tde = config::enable_transparent_data_encryption;
    config::enable_transparent_data_encryption = true;
    DeferOp tde_guard([&]() { config::enable_transparent_data_encryption = old_enable_tde; });

    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_full, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPDATE_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_partial, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        bool has_encrypted_dcg = false;
        for (const auto& entry : metadata->dcg_meta().dcgs()) {
            const auto& dcg_ver = entry.second;
            if (dcg_ver.encryption_metas_size() > 0) {
                has_encrypted_dcg = true;
                break;
            }
        }
        ASSERT_TRUE(has_encrypted_dcg);
    }

    std::vector<int> keys_only(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) keys_only[i] = i;
    auto c0_only = Int32Column::create();
    c0_only->append_numbers(keys_only.data(), keys_only.size() * sizeof(int));
    Chunk::SlotHashMap slot_only;
    slot_only[0] = 0;
    Chunk c0_chunk({std::move(c0_only)}, slot_only);

    std::vector<SlotDescriptor> key_slots;
    key_slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
    std::vector<SlotDescriptor*> key_slot_ptrs;
    key_slot_ptrs.emplace_back(&key_slots[0]);

    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&key_slot_ptrs)
                                                   .set_partial_update_mode(PartialUpdateMode::ROW_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(c0_chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c1 == c0 * 7) && (c2 == c0 * 4); }));
}

// Regression tests for column-mode partial update (PCU) under schema drift.
//
// Background: PCU records the column id (cid) of target columns at write time
// in the txn log. If ALTER TABLE changes the schema before publish, those cids
// may no longer match the current schema. The handler must resolve target
// columns via their unique id (uid) instead of the stale cid; otherwise writes
// land on the wrong column or crash on type-mismatched column writers.
class LakePcuSchemaDriftTest : public TestBase {
public:
    LakePcuSchemaDriftTest() : TestBase(kTestDirectory) { build_default_schema(); }

    constexpr static const char* const kTestDirectory = "test_lake_pcu_schema_drift";
    constexpr static const int kChunkSize = 10;

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
        CHECK_OK(_tablet_mgr->create_schema_file(_tablet_metadata->id(), _tablet_metadata->schema()));
    }

    void TearDown() override {
        ExecEnv::GetInstance()->delete_file_thread_pool()->wait();
        remove_test_dir_or_die();
    }

protected:
    // Build default schema {c0(INT,key), v_int(INT,nullable), v_arr(ARRAY<INT>,nullable)}.
    void build_default_schema() {
        _tablet_metadata = std::make_shared<TabletMetadata>();
        _tablet_metadata->set_id(next_id());
        _tablet_metadata->set_version(1);
        _tablet_metadata->set_next_rowset_id(1);

        auto* schema = _tablet_metadata->mutable_schema();
        schema->set_id(next_id());
        schema->set_num_short_key_columns(1);
        schema->set_keys_type(PRIMARY_KEYS);
        schema->set_num_rows_per_row_block(65535);

        auto* c0 = schema->add_column();
        _c0_uid = next_id();
        c0->set_unique_id(_c0_uid);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);

        auto* v_int = schema->add_column();
        _v_int_uid = next_id();
        v_int->set_unique_id(_v_int_uid);
        v_int->set_name("v_int");
        v_int->set_type("INT");
        v_int->set_is_key(false);
        v_int->set_is_nullable(true);
        v_int->set_aggregation("REPLACE");

        auto* v_arr = schema->add_column();
        _v_arr_uid = next_id();
        v_arr->set_unique_id(_v_arr_uid);
        v_arr->set_name("v_arr");
        v_arr->set_type("ARRAY");
        v_arr->set_is_key(false);
        v_arr->set_is_nullable(true);
        v_arr->set_aggregation("REPLACE");
        auto* child = v_arr->add_children_columns();
        child->set_unique_id(next_id());
        child->set_name("element");
        child->set_type("INT");
        child->set_is_nullable(true);

        _tablet_schema = TabletSchema::create(*schema);

        // Build slot descriptors. Slot id <-> column id mapping mirrors LakePartialUpdateTestBase.
        _slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
        _slots.emplace_back(1, "v_int", TypeDescriptor{LogicalType::TYPE_INT});
        _slots.emplace_back(2, "v_arr", TypeDescriptor::create_array_type(TypeDescriptor{LogicalType::TYPE_INT}));

        _slot_pointers_full.emplace_back(&_slots[0]);
        _slot_pointers_full.emplace_back(&_slots[1]);
        _slot_pointers_full.emplace_back(&_slots[2]);

        _slot_pointers_v_arr.emplace_back(&_slots[0]);
        _slot_pointers_v_arr.emplace_back(&_slots[2]);

        _slot_pointers_v_int.emplace_back(&_slots[0]);
        _slot_pointers_v_int.emplace_back(&_slots[1]);

        _slot_cid_map.emplace(0, 0);
        _slot_cid_map.emplace(1, 1);
        _slot_cid_map.emplace(2, 2);
    }

    // Build an ARRAY<INT> nullable column: row i = [i*scale, i*scale+1].
    ColumnPtr build_array_column(int n_rows, int scale) {
        auto element = Int32Column::create();
        auto null_column = NullColumn::create();
        auto offsets = UInt32Column::create();
        offsets->append(0);
        for (int i = 0; i < n_rows; i++) {
            element->append(i * scale);
            null_column->append(0);
            element->append(i * scale + 1);
            null_column->append(0);
            offsets->append((i + 1) * 2);
        }
        auto nullable_element = NullableColumn::create(std::move(element), std::move(null_column));
        auto array_col = ArrayColumn::create(std::move(nullable_element), std::move(offsets));
        // Wrap in NullableColumn since the outer v_arr is nullable.
        auto outer_null = NullColumn::create();
        for (int i = 0; i < n_rows; i++) outer_null->append(0);
        return NullableColumn::create(std::move(array_col), std::move(outer_null));
    }

    // Full-row chunk: c0=[0..N-1], v_int=[100..100+N-1], v_arr=[i*10, i*10+1].
    Chunk make_full_chunk(int n_rows) {
        auto c0 = Int32Column::create();
        auto v_int = Int32Column::create();
        for (int i = 0; i < n_rows; i++) {
            c0->append(i);
            v_int->append(100 + i);
        }
        auto v_arr = build_array_column(n_rows, /*scale=*/10);
        return Chunk({std::move(c0), std::move(v_int), std::move(v_arr)}, _slot_cid_map);
    }

    // Partial chunk for PCU on v_arr: only c0 + v_arr columns.
    // v_arr[i] = [i*scale, i*scale+1].
    Chunk make_partial_chunk_v_arr(int n_rows, int scale) {
        auto c0 = Int32Column::create();
        for (int i = 0; i < n_rows; i++) c0->append(i);
        auto v_arr = build_array_column(n_rows, scale);
        // Slot id 0 -> column index 0, slot id 2 -> column index 1 (v_arr is 2nd in this partial chunk)
        Chunk::SlotHashMap partial_map;
        partial_map.emplace(0, 0);
        partial_map.emplace(2, 1);
        return Chunk({std::move(c0), std::move(v_arr)}, partial_map);
    }

    // Verify v_arr contents after publish. Also asserts:
    //   - inserted column c_new (created by AddColumn) is all NULL
    //   - v_int unchanged at base value (100+i)
    //   - row count matches kChunkSize
    // expected_v_arr_scale: each row's v_arr should be [rowid*scale, rowid*scale+1].
    void verify_v_arr_content(int64_t version, int expected_v_arr_scale) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        auto tablet_schema = TabletSchema::create(metadata->schema());
        auto schema = tablet_schema->schema();
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkHelper::new_chunk(*schema, 128);

        // Locate column indexes by name in the post-ALTER schema.
        int c0_idx = -1, v_int_idx = -1, v_arr_idx = -1, c_new_idx = -1;
        for (size_t i = 0; i < tablet_schema->num_columns(); i++) {
            const auto& name = tablet_schema->column(i).name();
            if (name == "c0")
                c0_idx = static_cast<int>(i);
            else if (name == "v_int")
                v_int_idx = static_cast<int>(i);
            else if (name == "v_arr")
                v_arr_idx = static_cast<int>(i);
            else
                c_new_idx = static_cast<int>(i);
        }
        ASSERT_EQ(c0_idx, 0);
        ASSERT_EQ(c_new_idx, 1);
        ASSERT_EQ(v_int_idx, 2);
        ASSERT_EQ(v_arr_idx, 3);

        int64_t total = 0;
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            CHECK_OK(st);
            for (int i = 0; i < chunk->num_rows(); i++) {
                int rowid = chunk->columns()[c0_idx]->get(i).get_int32();
                EXPECT_TRUE(chunk->columns()[c_new_idx]->get(i).is_null())
                        << "rowid=" << rowid << " c_new should be NULL";
                EXPECT_EQ(100 + rowid, chunk->columns()[v_int_idx]->get(i).get_int32())
                        << "rowid=" << rowid << " v_int drifted";
                auto arr = chunk->columns()[v_arr_idx]->get(i).get_array();
                ASSERT_EQ(2u, arr.size()) << "rowid=" << rowid;
                EXPECT_EQ(rowid * expected_v_arr_scale, arr[0].get_int32()) << "rowid=" << rowid;
                EXPECT_EQ(rowid * expected_v_arr_scale + 1, arr[1].get_int32()) << "rowid=" << rowid;
            }
            total += chunk->num_rows();
            chunk->reset();
        }
        EXPECT_EQ(kChunkSize, total);
    }

    // Partial chunk for PCU on v_int: only c0 + v_int columns.
    // v_int[i] = delta + i.
    Chunk make_partial_chunk_v_int(int n_rows, int delta) {
        auto c0 = Int32Column::create();
        auto v_int = Int32Column::create();
        for (int i = 0; i < n_rows; i++) {
            c0->append(i);
            v_int->append(delta + i);
        }
        Chunk::SlotHashMap partial_map;
        partial_map.emplace(0, 0);
        partial_map.emplace(1, 1);
        return Chunk({std::move(c0), std::move(v_int)}, partial_map);
    }

    // Verify v_int = delta+i (post-fix correct); v_arr at base [i*10, i*10+1] (unchanged).
    void verify_v_int_content(int64_t version, int delta) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        auto tablet_schema = TabletSchema::create(metadata->schema());
        auto schema = tablet_schema->schema();
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkHelper::new_chunk(*schema, 128);

        // Post-ALTER schema layout: [c0, c_new, v_int, v_arr].
        int c0_idx = -1, c_new_idx = -1, v_int_idx = -1, v_arr_idx = -1;
        for (size_t i = 0; i < tablet_schema->num_columns(); i++) {
            const auto& name = tablet_schema->column(i).name();
            if (name == "c0")
                c0_idx = static_cast<int>(i);
            else if (name == "v_int")
                v_int_idx = static_cast<int>(i);
            else if (name == "v_arr")
                v_arr_idx = static_cast<int>(i);
            else
                c_new_idx = static_cast<int>(i);
        }
        ASSERT_EQ(c0_idx, 0);
        ASSERT_EQ(c_new_idx, 1);
        ASSERT_EQ(v_int_idx, 2);
        ASSERT_EQ(v_arr_idx, 3);

        int64_t total = 0;
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            CHECK_OK(st);
            for (int i = 0; i < chunk->num_rows(); i++) {
                int rowid = chunk->columns()[c0_idx]->get(i).get_int32();
                EXPECT_EQ(delta + rowid, chunk->columns()[v_int_idx]->get(i).get_int32())
                        << "rowid=" << rowid << " v_int silently drifted";
                auto arr = chunk->columns()[v_arr_idx]->get(i).get_array();
                ASSERT_EQ(2u, arr.size()) << "rowid=" << rowid;
                EXPECT_EQ(rowid * 10, arr[0].get_int32()) << "rowid=" << rowid;
                EXPECT_EQ(rowid * 10 + 1, arr[1].get_int32()) << "rowid=" << rowid;
            }
            total += chunk->num_rows();
            chunk->reset();
        }
        EXPECT_EQ(kChunkSize, total);
    }

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::vector<SlotDescriptor> _slots;
    std::vector<SlotDescriptor*> _slot_pointers_full;
    std::vector<SlotDescriptor*> _slot_pointers_v_arr;
    std::vector<SlotDescriptor*> _slot_pointers_v_int;
    Chunk::SlotHashMap _slot_cid_map;
    int64_t _partition_id = 4561;
    uint32_t _c0_uid = 0;
    uint32_t _v_int_uid = 0;
    uint32_t _v_arr_uid = 0;
};

// PCU targets an ARRAY column whose cid is shifted by a subsequent ADD COLUMN.
// Without uid-based resolution the write hits a non-array column writer and
// crashes inside ArrayColumnWriter::append; this test guards against that
// regression by asserting the array values are written to the correct column.
TEST_F(LakePcuSchemaDriftTest, WriteThenAddColumnAfterPublish_ArrayCrashRegression) {
    auto tablet_id = _tablet_metadata->id();
    auto version = 1;

    // ---- Step A: write base full row, publish v2 ----
    {
        auto chunk = make_full_chunk(kChunkSize);
        std::vector<uint32_t> indexes(kChunkSize);
        std::iota(indexes.begin(), indexes.end(), 0);
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // ---- Step B: PCU partial update on v_arr (writes txn_log under OLD schema) ----
    auto pcu_txn_id = next_id();
    {
        auto chunk = make_partial_chunk_v_arr(kChunkSize, /*scale=*/100);
        std::vector<uint32_t> indexes(kChunkSize);
        std::iota(indexes.begin(), indexes.end(), 0);
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(pcu_txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers_v_arr)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPDATE_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }

    // ---- Step C: ALTER ADD COLUMN at pos=1 (between c0 and v_int) ----
    {
        ASSIGN_OR_ABORT(auto latest_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto new_metadata = std::make_shared<TabletMetadataPB>(*latest_metadata);
        auto* schema_pb = new_metadata->mutable_schema();
        AddColumn modifier(/*pos=*/1, "BIGINT", /*nullable=*/true, /*default=*/"NULL");
        modifier.modify(schema_pb);
        schema_pb->set_id(next_id());
        schema_pb->set_schema_version(schema_pb->schema_version() + 1);
        new_metadata->set_version(version + 1);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(new_metadata));
        ASSERT_OK(_tablet_mgr->create_schema_file(tablet_id, *schema_pb));
        version++;
    }

    // ---- Step D: publish PCU under NEW schema. Pre-fix: segfault. Post-fix: OK. ----
    ASSERT_OK(publish_single_version(tablet_id, version + 1, pcu_txn_id).status());
    version++;

    // ---- Step E: read & verify ----
    verify_v_arr_content(version, /*expected_v_arr_scale=*/100);
}

// PCU targets a fixed-length INT column whose cid is shifted by ADD COLUMN.
// The bug here was silent data corruption: writes landed on the newly inserted
// BIGINT column without any error. This test verifies the values are routed
// back to the original column via uid lookup.
TEST_F(LakePcuSchemaDriftTest, WriteThenAddColumnAfterPublish_FixedLengthDriftIsSilent) {
    auto tablet_id = _tablet_metadata->id();
    auto version = 1;

    // base full-row write
    {
        auto chunk = make_full_chunk(kChunkSize);
        std::vector<uint32_t> indexes(kChunkSize);
        std::iota(indexes.begin(), indexes.end(), 0);
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // PCU partial update on v_int (writes 200+i)
    auto pcu_txn_id = next_id();
    {
        auto chunk = make_partial_chunk_v_int(kChunkSize, /*delta=*/200);
        std::vector<uint32_t> indexes(kChunkSize);
        std::iota(indexes.begin(), indexes.end(), 0);
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(pcu_txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers_v_int)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPDATE_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }

    // ALTER ADD COLUMN at pos=1
    {
        ASSIGN_OR_ABORT(auto latest_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto new_metadata = std::make_shared<TabletMetadataPB>(*latest_metadata);
        auto* schema_pb = new_metadata->mutable_schema();
        AddColumn modifier(1, "BIGINT", true, "NULL");
        modifier.modify(schema_pb);
        schema_pb->set_id(next_id());
        schema_pb->set_schema_version(schema_pb->schema_version() + 1);
        new_metadata->set_version(version + 1);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(new_metadata));
        ASSERT_OK(_tablet_mgr->create_schema_file(tablet_id, *schema_pb));
        version++;
    }

    // publish PCU
    ASSERT_OK(publish_single_version(tablet_id, version + 1, pcu_txn_id).status());
    version++;

    // verify: v_int must be 200+i (not base 100+i); v_arr must be base [i*10, i*10+1]
    verify_v_int_content(version, /*delta=*/200);
}

// A PCU target column is dropped by ALTER between write and publish. The
// handler must surface a clean InternalError referencing the missing unique
// id, rather than dereferencing a stale cid or producing corrupt output.
TEST_F(LakePcuSchemaDriftTest, WriteThenDropTargetColumn_ReturnsInternalError) {
    auto tablet_id = _tablet_metadata->id();
    auto version = 1;

    // base full-row write
    {
        auto chunk = make_full_chunk(kChunkSize);
        std::vector<uint32_t> indexes(kChunkSize);
        std::iota(indexes.begin(), indexes.end(), 0);
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // PCU partial update on v_arr (write while v_arr still exists)
    auto pcu_txn_id = next_id();
    {
        auto chunk = make_partial_chunk_v_arr(kChunkSize, 100);
        std::vector<uint32_t> indexes(kChunkSize);
        std::iota(indexes.begin(), indexes.end(), 0);
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(pcu_txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers_v_arr)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPDATE_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }

    // ALTER DROP COLUMN v_arr (col_idx=2 in default schema)
    {
        ASSIGN_OR_ABORT(auto latest_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto new_metadata = std::make_shared<TabletMetadataPB>(*latest_metadata);
        auto* schema_pb = new_metadata->mutable_schema();
        DropColumn modifier(/*col_idx=*/2);
        modifier.modify(schema_pb);
        schema_pb->set_id(next_id());
        schema_pb->set_schema_version(schema_pb->schema_version() + 1);
        new_metadata->set_version(version + 1);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(new_metadata));
        ASSERT_OK(_tablet_mgr->create_schema_file(tablet_id, *schema_pb));
        version++;
    }

    // publish PCU under new schema — expect failure.
    auto res = publish_single_version(tablet_id, version + 1, pcu_txn_id);
    auto st = res.status();
    ASSERT_FALSE(st.ok()) << "publish should fail when PCU target column is dropped";
    EXPECT_TRUE(st.is_internal_error()) << "got: " << st.to_string();
    EXPECT_NE(std::string::npos, st.message().find("unique id"))
            << "expected 'unique id' in message; got: " << st.message();
}

// A JSON column-mode update exercises the table config after the publish metacache is pruned.
class LakeColumnModeFlatJsonConfigTest : public TestBase {
public:
    LakeColumnModeFlatJsonConfigTest() : TestBase(kTestDirectory) {
        _tablet_metadata = std::make_shared<TabletMetadata>();
        _tablet_metadata->set_id(next_id());
        _tablet_metadata->set_version(1);
        _tablet_metadata->set_next_rowset_id(1);

        //  | column | type | KEY | NULL |
        //  +--------+------+-----+------+
        //  |   c0   |  INT | YES |  NO  |
        //  |   c1   |  INT | NO  |  YES |
        //  |   c2   | JSON | NO  |  YES |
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
            c1->set_is_nullable(true);
            c1->set_aggregation("REPLACE");
        }
        auto c2 = schema->add_column();
        {
            c2->set_unique_id(next_id());
            c2->set_name("c2");
            c2->set_type("JSON");
            c2->set_is_key(false);
            c2->set_is_nullable(true);
            c2->set_aggregation("REPLACE");
        }

        // The partial update carries the key and the JSON column only, so the .cols file it produces
        // holds exactly the JSON column -- the thing under test.
        _slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
        _slots.emplace_back(2, "c2", TypeDescriptor{LogicalType::TYPE_JSON});
        _slot_pointers.emplace_back(&_slots[0]);
        _slot_pointers.emplace_back(&_slots[1]);

        _full_slot_cid_map.emplace(0, 0);
        _full_slot_cid_map.emplace(1, 1);
        _full_slot_cid_map.emplace(2, 2);
        _partial_slot_cid_map.emplace(0, 0);
        _partial_slot_cid_map.emplace(2, 1);

        _tablet_schema = TabletSchema::create(*schema);
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
        CHECK_OK(_tablet_mgr->create_schema_file(_tablet_metadata->id(), _tablet_metadata->schema()));
    }

    void TearDown() override { remove_test_dir_or_die(); }

    // The table was created with the given "flat_json.enable"; the other knobs keep the be.conf
    // defaults, exactly as an FE-issued TFlatJsonConfig does.
    void set_table_flat_json_enable(bool enable) {
        auto* flat_json_config = _tablet_metadata->mutable_flat_json_config();
        flat_json_config->set_flat_json_enable(enable);
        flat_json_config->set_flat_json_null_factor(config::json_flat_null_factor);
        flat_json_config->set_flat_json_sparsity_factor(config::json_flat_sparsity_factor);
        flat_json_config->set_flat_json_max_column_max(config::json_flat_column_max);
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    // Rows whose JSON values all share the same two keys, i.e. the shape the flattener does extract.
    Chunk generate_data(int64_t chunk_size, bool partial, int update_ratio) {
        auto c0 = Int32Column::create();
        auto c2 = JsonColumn::create();
        for (int i = 0; i < chunk_size; i++) {
            c0->append(i);
            auto json = JsonValue::parse(strings::Substitute(R"({"a": $0, "b": $1})", i, i * update_ratio));
            CHECK(json.ok());
            c2->append(&json.value());
        }
        if (partial) {
            return Chunk({std::move(c0), std::move(c2)}, _partial_slot_cid_map);
        }
        auto c1 = Int32Column::create();
        for (int i = 0; i < chunk_size; i++) {
            c1->append(i * update_ratio);
        }
        return Chunk({std::move(c0), std::move(c1), std::move(c2)}, _full_slot_cid_map);
    }

    // Every physical place the JSON column ends up, as <where, was it written flat>: the base
    // segments of every rowset, and the .cols delta column groups the update produced.
    std::vector<std::pair<std::string, bool>> collect_json_column_forms(int64_t version) {
        std::vector<std::pair<std::string, bool>> forms;
        const auto tablet_id = _tablet_metadata->id();
        auto metadata = _tablet_mgr->get_tablet_metadata(tablet_id, version).value();
        const auto j_uid = static_cast<size_t>(_tablet_schema->column(2).unique_id());
        auto fs = FileSystem::CreateSharedFromString(kTestDirectory).value();
        auto form_of = [&](const std::string& kind, const std::string& name) {
            auto path = _tablet_mgr->segment_location(tablet_id, name);
            auto segment = Segment::open(fs, FileInfo{path}, 0, _tablet_schema).value();
            const ColumnReader* reader = segment->column_with_uid(j_uid);
            if (reader != nullptr) {
                forms.emplace_back(kind + " " + name, reader->is_flat_json());
            }
        };
        for (const auto& rowset : metadata->rowsets()) {
            for (const auto& name : rowset.segments()) {
                form_of("segment", name);
            }
        }
        for (const auto& [rssid, dcg_ver] : metadata->dcg_meta().dcgs()) {
            for (const auto& name : dcg_ver.column_files()) {
                form_of("cols", name);
            }
        }
        return forms;
    }

    // One full load, then one COLUMN_UPDATE_MODE partial update of the JSON column, with the
    // metacache pruned in between so the publish runs against a cold cache the way it does after a
    // BE restart. Returns the physical form of the JSON column everywhere it landed.
    std::vector<std::pair<std::string, bool>> load_then_column_update_with_cold_cache(int64_t chunk_size) {
        const auto tablet_id = _tablet_metadata->id();
        auto indexes = std::vector<uint32_t>(chunk_size);
        std::iota(indexes.begin(), indexes.end(), 0);
        int64_t version = 1;

        auto chunk_full = generate_data(chunk_size, false, 3);
        {
            const auto txn_id = next_id();
            auto delta_writer = DeltaWriterBuilder()
                                        .set_tablet_manager(_tablet_mgr.get())
                                        .set_tablet_id(tablet_id)
                                        .set_txn_id(txn_id)
                                        .set_partition_id(_partition_id)
                                        .set_mem_tracker(_mem_tracker.get())
                                        .set_schema_id(_tablet_schema->id())
                                        .build()
                                        .value();
            CHECK_OK(delta_writer->open());
            CHECK_OK(delta_writer->write(chunk_full, indexes.data(), indexes.size()));
            CHECK_OK(delta_writer->finish_with_txnlog());
            delta_writer->close();
            CHECK_OK(publish_single_version(tablet_id, ++version, txn_id).status());
        }

        auto chunk_partial = generate_data(chunk_size, true, 5);
        const auto txn_id = next_id();
        auto delta_writer = DeltaWriterBuilder()
                                    .set_tablet_manager(_tablet_mgr.get())
                                    .set_tablet_id(tablet_id)
                                    .set_txn_id(txn_id)
                                    .set_partition_id(_partition_id)
                                    .set_mem_tracker(_mem_tracker.get())
                                    .set_schema_id(_tablet_schema->id())
                                    .set_slot_descriptors(&_slot_pointers)
                                    .set_partial_update_mode(PartialUpdateMode::COLUMN_UPDATE_MODE)
                                    .build()
                                    .value();
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(chunk_partial, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();

        // What a BE restart leaves behind: the tablet metadata is no longer cached, so a writer that
        // asks the cache for the table's flat JSON config gets nothing back.
        _tablet_mgr->metacache()->prune();
        CHECK(_tablet_mgr->get_latest_cached_tablet_metadata(tablet_id) == nullptr);

        CHECK_OK(publish_single_version(tablet_id, ++version, txn_id).status());
        return collect_json_column_forms(version);
    }

    constexpr static const char* const kTestDirectory = "test_lake_column_mode_flat_json_config";

protected:
    constexpr static int64_t kChunkSize = 128;

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = next_id();
    std::vector<SlotDescriptor> _slots;
    std::vector<SlotDescriptor*> _slot_pointers;
    Chunk::SlotHashMap _full_slot_cid_map;
    Chunk::SlotHashMap _partial_slot_cid_map;
};

TEST_F(LakeColumnModeFlatJsonConfigTest, column_update_keeps_table_flat_json_config_on_cold_cache) {
    // The defect only shows when the be.conf global says "flatten": the table's "do not" is then the
    // only thing that can stop it.
    ASSERT_TRUE(config::enable_json_flat) << "test assumes the be.conf default";
    set_table_flat_json_enable(false);

    auto forms = load_then_column_update_with_cold_cache(kChunkSize);

    size_t num_segments = 0;
    size_t num_cols = 0;
    for (const auto& [where, is_flat] : forms) {
        (where.rfind("cols ", 0) == 0 ? num_cols : num_segments)++;
    }
    // Guard against a vacuous pass: without a .cols file the loop below proves nothing about the
    // SegmentWriter the column-mode apply builds.
    ASSERT_GT(num_segments, 0u);
    ASSERT_GT(num_cols, 0u) << "the update did not produce a delta column group";
    for (const auto& [where, is_flat] : forms) {
        EXPECT_FALSE(is_flat) << where << " ignored the table's flat_json.enable=false";
    }
}

// Control: a table that sets no flat_json property at all carries no flat_json_config, and every
// writer must keep following config::enable_json_flat -- a cold cache must not change that either.
TEST_F(LakeColumnModeFlatJsonConfigTest, column_update_follows_globals_when_table_sets_no_config) {
    ASSERT_TRUE(config::enable_json_flat) << "test assumes the be.conf default";
    ASSERT_FALSE(_tablet_metadata->has_flat_json_config());

    auto forms = load_then_column_update_with_cold_cache(kChunkSize);

    size_t num_cols = 0;
    for (const auto& [where, is_flat] : forms) {
        if (where.rfind("cols ", 0) == 0) {
            num_cols++;
        }
    }
    ASSERT_GT(num_cols, 0u) << "the update did not produce a delta column group";
    for (const auto& [where, is_flat] : forms) {
        EXPECT_TRUE(is_flat) << where << " should still follow config::enable_json_flat";
    }
}

} // namespace starrocks::lake
