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

#include <random>

#include "column/array_column.h"
#include "column/chunk.h"
#include "column/datum_convert.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/schema.h"
#include "column/vectorized_fwd.h"
#include "common/logging.h"
#include "fs/key_cache.h"
#include "storage/chunk_helper.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/test_util.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_options.h"
#include "storage/tablet_schema.h"
#include "testutil/assert.h"
#include "testutil/id_generator.h"
#include "testutil/sync_point.h"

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

INSTANTIATE_TEST_SUITE_P(
        LakePartialUpdateTest, LakePartialUpdateTest,
        ::testing::Values(PrimaryKeyParam{true}, PrimaryKeyParam{false},
                          PrimaryKeyParam{true, PersistentIndexTypePB::CLOUD_NATIVE},
                          PrimaryKeyParam{.enable_persistent_index = true,
                                          .partial_update_mode = PartialUpdateMode::COLUMN_UPDATE_MODE},
                          PrimaryKeyParam{.enable_persistent_index = false,
                                          .partial_update_mode = PartialUpdateMode::COLUMN_UPDATE_MODE}));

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

<<<<<<< HEAD
=======
// A primary key tablet with a JSON column, for a column-mode partial update followed by a compaction.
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

    void TearDown() override {
        StorageEngine::instance()->wait_storage_cleanup_tasks();
        remove_test_dir_or_die();
    }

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
        auto fs = FileSystemFactory::CreateSharedFromString(kTestDirectory).value();
        auto form_of = [&](const std::string& kind, const std::string& name) {
            auto path = _tablet_mgr->segment_location(tablet_id, name);
            auto segment = Segment::open(fs, FileInfo{path}, 0, _tablet_schema).value();
            const ColumnReader* reader = segment->column_with_uid(j_uid);
            if (reader != nullptr) {
                forms.emplace_back(kind + " " + name, reader->is_flat_json());
            }
        };
        for (const auto& rowset : metadata->rowsets()) {
            for (const auto& seg_meta : rowset.segment_metas()) {
                form_of("segment", seg_meta.filename());
            }
        }
        for (const auto& [rssid, dcg_ver] : metadata->dcg_meta().dcgs()) {
            for (const auto& name : dcg_ver.column_files()) {
                form_of("cols", name);
            }
        }
        return forms;
    }

    // Whether a delta column group of |metadata| holds the column with |unique_id|.
    static bool has_dcg_of(const TabletMetadataPB& metadata, int32_t unique_id) {
        for (const auto& [_, dcg] : metadata.dcg_meta().dcgs()) {
            for (const auto& ids : dcg.unique_column_ids()) {
                for (auto id : ids.column_ids()) {
                    if (static_cast<int64_t>(id) == unique_id) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    // Three rowsets of {"a": key, "b": 3 * key}; a column-mode partial update of the keys |updated| picks to a
    // document with a key the segments never had (kNew) and a string where they have the BIGINT sub-column a;
    // then a compaction of all of it, writing its output as the chunks arrive when |stream_output|. Every document
    // must read the same before and after the compaction, and the compacted JSON column must be flat.
    void column_update_then_compaction(bool (*updated)(int), bool stream_output) {
        // Three small rowsets: let the primary key compaction policy pick them.
        ConfigResetGuard<int64_t> min_input_guard(&config::lake_pk_compaction_min_input_segments, 1);
        set_table_flat_json_enable(true);
        const auto tablet_id = _tablet_metadata->id();
        const auto json_uid = _tablet_schema->column(2).unique_id();
        auto table_flat_json_config = std::make_shared<FlatJsonConfig>();
        table_flat_json_config->update(_tablet_metadata->flat_json_config());
        int64_t version = 1;

        auto write = [&](const Chunk& chunk, uint32_t begin, uint32_t end, bool column_mode) {
            auto indexes = std::vector<uint32_t>(end - begin);
            std::iota(indexes.begin(), indexes.end(), begin);
            const auto txn_id = next_id();
            DeltaWriterBuilder builder;
            builder.set_tablet_manager(_tablet_mgr.get())
                    .set_tablet_id(tablet_id)
                    .set_txn_id(txn_id)
                    .set_partition_id(_partition_id)
                    .set_mem_tracker(_mem_tracker.get())
                    .set_schema_id(_tablet_schema->id())
                    .set_flat_json_config(table_flat_json_config);
            if (column_mode) {
                builder.set_slot_descriptors(&_slot_pointers)
                        .set_partial_update_mode(PartialUpdateMode::COLUMN_UPDATE_MODE);
            }
            auto delta_writer = builder.build().value();
            CHECK_OK(delta_writer->open());
            CHECK_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
            CHECK_OK(delta_writer->finish_with_txnlog());
            delta_writer->close();
            CHECK_OK(publish_single_version(tablet_id, ++version, txn_id).status());
        };

        // The keys not updated keep the loaded {"a": key, "b": 3 * key}.
        auto expected = [&](int key) {
            return updated(key) ? strings::Substitute(R"({"a": "s$0", "kNew": $0})", key)
                                : strings::Substitute(R"({"a": $0, "b": $1})", key, key * 3);
        };

        auto chunk_full = generate_data(kChunkSize, false, 3);
        write(chunk_full, 0, 43, false);
        write(chunk_full, 43, 86, false);
        write(chunk_full, 86, static_cast<uint32_t>(kChunkSize), false);
        {
            auto c0 = Int32Column::create();
            auto c2 = JsonColumn::create();
            for (int key = 0; key < kChunkSize; key++) {
                if (!updated(key)) {
                    continue;
                }
                c0->append(key);
                ASSIGN_OR_ABORT(auto json, JsonValue::parse(expected(key)));
                c2->append(&json);
            }
            Chunk chunk_partial({std::move(c0), std::move(c2)}, _partial_slot_cid_map);
            write(chunk_partial, 0, static_cast<uint32_t>(chunk_partial.num_rows()), true);
        }

        auto check_documents = [&](const char* when) {
            ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
            auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
            ASSERT_OK(reader->prepare());
            ASSERT_OK(reader->open(TabletReaderParams()));
            auto chunk = ChunkFactory::new_chunk(*_schema, 128);
            std::vector<bool> seen(kChunkSize, false);
            while (true) {
                auto st = reader->get_next(chunk.get());
                if (st.is_end_of_file()) {
                    break;
                }
                ASSERT_OK(st);
                for (size_t i = 0; i < chunk->num_rows(); i++) {
                    const int key = chunk->get_column_by_index(0)->get(i).get_int32();
                    ASSERT_TRUE(key >= 0 && key < kChunkSize && !seen[key]) << when << ", key " << key;
                    seen[key] = true;
                    const auto datum = chunk->get_column_by_index(2)->get(i);
                    ASSERT_FALSE(datum.is_null()) << when << ", key " << key;
                    ASSIGN_OR_ABORT(auto want, JsonValue::parse(expected(key)));
                    EXPECT_EQ(want.to_string_uncheck(), datum.get_json()->to_string_uncheck())
                            << when << ", key " << key;
                }
                chunk->reset();
            }
            EXPECT_EQ(kChunkSize, std::count(seen.begin(), seen.end(), true)) << when;
        };

        ASSIGN_OR_ABORT(auto updated_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        ASSERT_EQ(3, updated_metadata->rowsets_size());
        ASSERT_TRUE(has_dcg_of(*updated_metadata, json_uid)) << "the update did not produce a delta column group";
        ASSERT_FALSE(has_dcg_of(*updated_metadata, _tablet_schema->column(1).unique_id()));
        check_documents("before compaction");

        {
            // A budget of 8 bytes makes the compaction's JSON column writer stream from the first chunk on.
            ConfigResetGuard<int64_t> mem_limit_guard(&config::compaction_memory_limit_per_worker,
                                                      stream_output ? 8 : config::compaction_memory_limit_per_worker);
            const auto txn_id = next_id();
            auto task_context =
                    std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
            ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
            ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
            ASSERT_OK(publish_single_version(tablet_id, ++version, txn_id).status());
        }
        ASSIGN_OR_ABORT(auto compacted, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        ASSERT_EQ(1, compacted->rowsets_size());
        ASSERT_FALSE(has_dcg_of(*compacted, json_uid));
        check_documents("after compaction");
        for (const auto& [where, is_flat] : collect_json_column_forms(version)) {
            EXPECT_TRUE(is_flat) << where;
        }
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

// A column-mode partial update gives a segment a .cols delta column group holding the whole new JSON column, and
// the segment iterator reads that column from the .cols file. Compaction derived the flat JSON layout from the
// segments' own column readers and read the .cols values through it, so a string written over the segments' BIGINT
// sub-column a came back NULL and the compaction wrote what it read (RB-1351). The layout now comes from the .cols
// file's reader for such a segment.
TEST_F(LakeColumnModeFlatJsonConfigTest, compaction_keeps_json_values_of_delta_column_groups) {
    ASSERT_NO_FATAL_FAILURE(column_update_then_compaction([](int key) { return key % 2 == 0; }, false));
}

// The same update applied through the spill: a nullable JSON column, written flat in the update file,
// goes through the spill's serialize and deserialize and must read back the same documents.
TEST_F(LakeColumnModeFlatJsonConfigTest, column_update_through_spill_keeps_json_values) {
    const std::string spill_dir = std::string(kTestDirectory) + "/pcu_spill";
    ASSERT_OK(fs::create_directories(spill_dir));
    ASSIGN_OR_ABORT(auto spill_fs, FileSystemFactory::CreateSharedFromString(spill_dir));
    auto spill_disk = std::make_shared<spill::Dir>(spill_dir, spill_fs, std::numeric_limits<int64_t>::max());
    spill::DirManager spill_dir_mgr(std::vector<spill::DirPtr>{spill_disk});
    auto* old_spill_dir_mgr = StorageEnv::GetInstance()->spill_dir_mgr();
    StorageEnv::GetInstance()->set_spill_dir_mgr(&spill_dir_mgr);
    DeferOp restore_dir([&]() { StorageEnv::GetInstance()->set_spill_dir_mgr(old_spill_dir_mgr); });
    ConfigResetGuard<int32_t> threshold_guard(&config::lake_pk_column_mode_spill_min_source_segments, 1);
    // Flush on every chunk of a few rows, so the rows of the update file are spread over many records.
    ConfigResetGuard<int64_t> buffer_guard(&config::lake_pk_column_mode_spill_buffer_bytes, 1);
    ConfigResetGuard<int32_t> chunk_size_guard(&config::pk_vector_chunk_size, 16);

    std::atomic<int> upt_reads{0};
    std::atomic<int> fallbacks{0};
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:upt_read",
                                          [&](void*) { upt_reads++; });
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::execute:spill_fallback",
                                          [&](void*) { fallbacks++; });
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::execute:spill_read_fallback",
                                          [&](void*) { fallbacks++; });
    // The buffer limit above is under the floor the pass raises it to.
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:min_buffer_bytes",
                                          [](void* arg) { *static_cast<int64_t*>(arg) = 0; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp sync_point_guard([]() {
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:min_buffer_bytes");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:upt_read");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::execute:spill_fallback");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::execute:spill_read_fallback");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    ASSERT_NO_FATAL_FAILURE(column_update_then_compaction([](int key) { return key % 2 == 0; }, false));
    EXPECT_GT(upt_reads.load(), 0);
    EXPECT_EQ(0, fallbacks.load());
    EXPECT_EQ(0, spill_disk->get_current_size());
}

// The same through a vertical compaction, which reads the JSON column in a column group of its own.
TEST_F(LakeColumnModeFlatJsonConfigTest, vertical_compaction_keeps_json_values_of_delta_column_groups) {
    ConfigResetGuard<int64_t> group_guard(&config::vertical_compaction_max_columns_per_group, 1);
    ASSERT_NO_FATAL_FAILURE(column_update_then_compaction([](int key) { return key % 2 == 0; }, false));
}

// Only the first rowset updated, so the layout is derived from one .cols reader and two segments' own readers, and
// the output written as the chunks arrive. The writer keeps streaming flat only while every chunk has one layout:
// a column read whole instead has none, and the output would be written as whole JSON.
TEST_F(LakeColumnModeFlatJsonConfigTest, compaction_streams_json_of_delta_column_groups_flat) {
    ASSERT_NO_FATAL_FAILURE(column_update_then_compaction([](int key) { return key < 43 && key % 2 == 0; }, true));
}

// A publish iterator narrowed to this tablet's slice of a shared post-split segment reports NO
// ownership mask -- every row it emitted is this tablet's -- so an empty mask cannot be read as "the
// iterator emitted the whole segment". Reading it that way sends the segment down the copy-and-append
// rewrite, which copies all of the source's written-column rows while appending only the emitted rows'
// resolved ones; the halves then disagree ("num rows written 0 is not equal to segment num rows 300")
// and the publish fails identically on every retry.
TEST(RowsetUpdateStateNarrowedEmitTest, an_emit_short_of_the_segment_owns_only_what_it_emitted) {
    Filter mask;
    // Narrowed: the iterator emitted 120 of the segment's 300 rows.
    EXPECT_TRUE(RowsetUpdateState::narrowed_emit_owns_only(/*emitted_rows=*/120, /*source_rows=*/300, &mask));
    ASSERT_EQ(120u, mask.size()) << "the mask must span exactly the rows the iterator emitted";
    EXPECT_EQ(120, std::count(mask.begin(), mask.end(), 1)) << "every emitted row is owned";
}

// The case that actually stalls production, and the reason this answers with a bool instead of through
// the mask's emptiness: a shared segment none of whose rows fall in this tablet's range makes the
// iterator emit NOTHING. "Own nothing" still means filter -- keep none of the source's rows and write
// an empty segment -- which is a different instruction from "was not narrowed at all".
TEST(RowsetUpdateStateNarrowedEmitTest, an_empty_narrowed_emit_still_owns_only_its_nothing) {
    Filter mask;
    EXPECT_TRUE(RowsetUpdateState::narrowed_emit_owns_only(/*emitted_rows=*/0, /*source_rows=*/300, &mask));
    EXPECT_TRUE(mask.empty()) << "owning no row is an empty mask, not the absence of one";
}

TEST(RowsetUpdateStateNarrowedEmitTest, a_whole_segment_emit_keeps_the_copy_and_append_rewrite) {
    Filter mask;
    // Not narrowed: the copy-and-append rewrite is correct as is, and must not be given a mask.
    EXPECT_FALSE(RowsetUpdateState::narrowed_emit_owns_only(/*emitted_rows=*/300, /*source_rows=*/300, &mask));
    EXPECT_TRUE(mask.empty());
    // An empty segment has nothing to narrow.
    EXPECT_FALSE(RowsetUpdateState::narrowed_emit_owns_only(/*emitted_rows=*/0, /*source_rows=*/0, &mask));
    EXPECT_TRUE(mask.empty());
    // An emit longer than its source is not a narrowing; leave it to the assertions downstream.
    EXPECT_FALSE(RowsetUpdateState::narrowed_emit_owns_only(/*emitted_rows=*/301, /*source_rows=*/300, &mask));
    EXPECT_TRUE(mask.empty());
}

// The statements of ONE multi-statement transaction that write the same tablet -- a SQL BEGIN ...
// COMMIT, published with a TxnInfoPB that carries each statement's load_id -- are applied together:
// TxnLogApplier folds every statement's op_write into one merged rowset (MetaFileBuilder::
// batch_apply_opwrite() per statement, then set_final_rowset()). These tests drive that path with
// row-mode partial updates through the real writer and publish_version(), once with the serial
// per-segment rewrite (one partial-update thread) and once with the parallel one.
class LakeMultiStatementPartialUpdateTest : public LakePartialUpdateTestBase, public testing::WithParamInterface<int> {
public:
    LakeMultiStatementPartialUpdateTest() : LakePartialUpdateTestBase(kTestDirectory) {
        _tablet_metadata->set_enable_persistent_index(true);
        _tablet_metadata->set_persistent_index_type(PersistentIndexTypePB::CLOUD_NATIVE);

        _c2_slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
        _c2_slots.emplace_back(2, "c2", TypeDescriptor{LogicalType::TYPE_INT});
        for (auto& slot : _c2_slots) {
            _c2_slot_pointers.emplace_back(&slot);
        }
    }

    void SetUp() override {
        LakePartialUpdateTestBase::SetUp();
        auto* pool = RuntimeEnv::GetInstance()->lake_partial_update_thread_pool();
        _saved_partial_update_threads = pool->max_threads();
        ASSERT_OK(pool->update_max_threads(GetParam()));
    }

    void TearDown() override {
        EXPECT_TRUE(RuntimeEnv::GetInstance()
                            ->lake_partial_update_thread_pool()
                            ->update_max_threads(_saved_partial_update_threads)
                            .ok());
        LakePartialUpdateTestBase::TearDown();
    }

    constexpr static const char* const kTestDirectory = "test_lake_multi_statement_partial_update";

protected:
    // The seeded rows carry c1 = 3 * c0 and c2 = 4 * c0, as generate_data() makes them; a partial
    // update of c1 writes 5 * c0 and one of c2 writes 7 * c0.
    constexpr static int kSeedC1 = 3;
    constexpr static int kSeedC2 = 4;
    constexpr static int kNewC1 = 5;
    constexpr static int kNewC2 = 7;

    enum class Write {
        kFullRow, // every column, seeded values
        kC1,      // row-mode partial update of c1
        kC2,      // row-mode partial update of c2
    };

    // A row as the reader returns it; nullopt is NULL.
    struct Row {
        std::optional<int32_t> c1;
        std::optional<int32_t> c2;
        bool operator==(const Row& other) const { return c1 == other.c1 && c2 == other.c2; }
    };

    static std::string to_string(const Row& row) {
        auto value = [](const std::optional<int32_t>& v) { return v.has_value() ? std::to_string(*v) : "NULL"; };
        return "(" + value(row.c1) + ", " + value(row.c2) + ")";
    }

    static std::vector<int> key_range(int begin, int end) {
        std::vector<int> result(end - begin);
        std::iota(result.begin(), result.end(), begin);
        return result;
    }

    static void add_rows(std::map<int, Row>* rows, const std::vector<int>& keys, int c1_factor, int c2_factor) {
        for (int key : keys) {
            (*rows)[key] = Row{key * c1_factor, key * c2_factor};
        }
    }

    static PUniqueId statement_load_id(int64_t lo) {
        PUniqueId id;
        id.set_hi(1);
        id.set_lo(lo);
        return id;
    }

    Chunk make_chunk(Write kind, const std::vector<int>& keys) {
        auto column = [&keys](int factor) {
            auto c = Int32Column::create();
            for (int key : keys) {
                c->append(key * factor);
            }
            return c;
        };
        Chunk::SlotHashMap slot_map;
        switch (kind) {
        case Write::kFullRow:
            return Chunk({column(1), column(kSeedC1), column(kSeedC2)}, _slot_cid_map);
        case Write::kC1:
            slot_map[0] = 0;
            slot_map[1] = 1;
            return Chunk({column(1), column(kNewC1)}, slot_map);
        case Write::kC2:
            slot_map[0] = 0;
            slot_map[2] = 1;
            return Chunk({column(1), column(kNewC2)}, slot_map);
        }
        return Chunk();
    }

    StatusOr<std::unique_ptr<DeltaWriter>> new_writer(int64_t tablet_id, int64_t txn_id, const PUniqueId* load_id,
                                                      Write kind) {
        DeltaWriterBuilder builder;
        builder.set_tablet_manager(_tablet_mgr.get())
                .set_tablet_id(tablet_id)
                .set_txn_id(txn_id)
                .set_partition_id(_partition_id)
                .set_mem_tracker(_mem_tracker.get())
                .set_schema_id(_tablet_schema->id());
        if (kind == Write::kC1) {
            builder.set_slot_descriptors(&_slot_pointers).set_partial_update_mode(PartialUpdateMode::ROW_MODE);
        } else if (kind == Write::kC2) {
            builder.set_slot_descriptors(&_c2_slot_pointers).set_partial_update_mode(PartialUpdateMode::ROW_MODE);
        }
        if (load_id != nullptr) {
            // A statement of a multi-statement transaction writes its own txn log, keyed by load_id.
            builder.set_load_id(*load_id).set_is_multi_statements_txn(true);
        }
        return builder.build();
    }

    void write_chunk(DeltaWriter* writer, Write kind, const std::vector<int>& keys) {
        auto chunk = make_chunk(kind, keys);
        std::vector<uint32_t> indexes(keys.size());
        std::iota(indexes.begin(), indexes.end(), 0);
        ASSERT_OK(writer->write(chunk, indexes.data(), indexes.size()));
    }

    // Write one statement to `tablet_id`, one segment per entry of `segments`: write_buffer_size is 1,
    // so every write() call flushes. A null `load_id` writes an ordinary single-statement load.
    void write_statement(int64_t tablet_id, int64_t txn_id, const PUniqueId* load_id, Write kind,
                         const std::vector<std::vector<int>>& segments) {
        ConfigResetGuard<int64_t> one_segment_per_write(&config::write_buffer_size, 1);
        ASSIGN_OR_ABORT(auto writer, new_writer(tablet_id, txn_id, load_id, kind));
        ASSERT_OK(writer->open());
        for (const auto& keys : segments) {
            ASSERT_NO_FATAL_FAILURE(write_chunk(writer.get(), kind, keys));
        }
        ASSERT_OK(writer->finish_with_txnlog());
        writer->close();
    }

    // Version `version` of `tablet_id`: one ordinary load of full rows for `keys`.
    void seed(int64_t tablet_id, int64_t version, const std::vector<int>& keys) {
        const int64_t txn_id = next_id();
        ASSERT_NO_FATAL_FAILURE(write_statement(tablet_id, txn_id, nullptr, Write::kFullRow, {keys}));
        ASSERT_OK(publish_single_version(tablet_id, version, txn_id).status());
    }

    // The statement's txn log holds `segments` segments and `dels` del files: the shape the test means
    // to publish.
    void expect_statement_shape(int64_t tablet_id, int64_t txn_id, const PUniqueId& load_id, int segments, int dels) {
        ASSIGN_OR_ABORT(auto log, _tablet_mgr->get_txn_log(tablet_id, txn_id, load_id));
        ASSERT_TRUE(log->has_op_write());
        EXPECT_EQ(segments, log->op_write().rowset().segment_metas_size());
        EXPECT_EQ(dels, log->op_write().dels_meta_size());
    }

    // Publish `txn_id` as the multi-statement transaction made of the statements written under
    // `load_ids`, with the TxnInfoPB the FE sends for a SQL BEGIN ... COMMIT.
    StatusOr<TabletMetadataPtr> publish_statements(int64_t tablet_id, int64_t new_version, int64_t txn_id,
                                                   const std::vector<PUniqueId>& load_ids) {
        auto txn_info = TEST_txn_info(txn_id, time(nullptr));
        for (const auto& load_id : load_ids) {
            txn_info.add_load_ids()->CopyFrom(load_id);
        }
        std::vector<TxnInfoPB> txns{std::move(txn_info)};
        return publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), new_version - 1, new_version, txns,
                               false);
    }

    // Every row of `tablet_id` visible at `version`, keyed by c0. A key read a second time is a
    // duplicate primary key and goes to `duplicates`.
    Status read_rows(int64_t tablet_id, int64_t version, std::map<int, Row>* rows, std::vector<int>* duplicates) {
        ASSIGN_OR_RETURN(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        RETURN_IF_ERROR(reader->prepare());
        RETURN_IF_ERROR(reader->open(TabletReaderParams()));
        auto chunk = ChunkFactory::new_chunk(*_schema, 128);
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            RETURN_IF_ERROR(st);
            const auto& columns = chunk->columns();
            for (size_t i = 0; i < chunk->num_rows(); i++) {
                const int key = columns[0]->get(i).get_int32();
                Row row;
                if (auto c1 = columns[1]->get(i); !c1.is_null()) {
                    row.c1 = c1.get_int32();
                }
                if (auto c2 = columns[2]->get(i); !c2.is_null()) {
                    row.c2 = c2.get_int32();
                }
                if (!rows->emplace(key, row).second) {
                    duplicates->push_back(key);
                }
            }
            chunk->reset();
        }
        return Status::OK();
    }

    // `tablet_id` at `version` holds exactly `expected`: the same keys, one live row per key, the same
    // values. Every difference is reported, so a failure shows all of the damage at once.
    void expect_rows(int64_t tablet_id, int64_t version, const std::map<int, Row>& expected) {
        std::map<int, Row> actual;
        std::vector<int> duplicates;
        ASSERT_OK(read_rows(tablet_id, version, &actual, &duplicates));
        EXPECT_TRUE(duplicates.empty()) << "duplicate primary keys: " << JoinInts(duplicates, ",");
        for (const auto& [key, row] : expected) {
            auto it = actual.find(key);
            if (it == actual.end()) {
                ADD_FAILURE() << "key " << key << " is missing, expected " << to_string(row);
            } else if (!(it->second == row)) {
                ADD_FAILURE() << "key " << key << " reads " << to_string(it->second) << ", expected " << to_string(row);
            }
        }
        for (const auto& [key, row] : actual) {
            if (expected.count(key) == 0) {
                ADD_FAILURE() << "key " << key << " " << to_string(row) << " should not exist";
            }
        }
    }

    std::vector<SlotDescriptor> _c2_slots;
    std::vector<SlotDescriptor*> _c2_slot_pointers;
    int _saved_partial_update_threads = 0;
};

// Two row-mode partial updates of different keys. The second statement has one segment more than the
// first, so its rewrite of segment 0 comes from the same position of its own op_write as the first
// statement's rewrite, and its rewrite of segment 1 from a position the first statement does not
// have. Each rewrite must replace its own statement's segment of the merged rowset.
TEST_P(LakeMultiStatementPartialUpdateTest, partial_updates_of_different_keys) {
    const int64_t tablet_id = _tablet_metadata->id();
    const auto g0 = key_range(0, 12);
    const auto g1 = key_range(12, 24);
    const auto g2 = key_range(24, 36);
    const auto g3 = key_range(36, 48);
    ASSERT_NO_FATAL_FAILURE(seed(tablet_id, 2, key_range(0, 48)));

    // version 3: BEGIN; UPDATE c1 of g0; UPDATE c2 of g2 and g3; COMMIT;
    const int64_t txn_id = next_id();
    const auto stmt1 = statement_load_id(1);
    const auto stmt2 = statement_load_id(2);
    ASSERT_NO_FATAL_FAILURE(write_statement(tablet_id, txn_id, &stmt1, Write::kC1, {g0}));
    ASSERT_NO_FATAL_FAILURE(write_statement(tablet_id, txn_id, &stmt2, Write::kC2, {g2, g3}));
    ASSERT_NO_FATAL_FAILURE(expect_statement_shape(tablet_id, txn_id, stmt1, 1, 0));
    ASSERT_NO_FATAL_FAILURE(expect_statement_shape(tablet_id, txn_id, stmt2, 2, 0));
    ASSERT_OK(publish_statements(tablet_id, 3, txn_id, {stmt1, stmt2}).status());

    std::map<int, Row> expected;
    add_rows(&expected, g0, kNewC1, kSeedC2);
    add_rows(&expected, g1, kSeedC1, kSeedC2);
    add_rows(&expected, g2, kSeedC1, kNewC2);
    add_rows(&expected, g3, kSeedC1, kNewC2);
    expect_rows(tablet_id, 3, expected);
}

// The second statement also updates keys the first one updated in the same transaction, so its rewrite
// has to read the column it does not write, c1, from the first statement's rows -- which exist only in
// the rowset this publish is still merging. Its segment 0 holds other keys, so a rewrite registered
// under the rssid of the first statement's segment would be read in their place.
TEST_P(LakeMultiStatementPartialUpdateTest, partial_update_of_keys_an_earlier_statement_updated) {
    const int64_t tablet_id = _tablet_metadata->id();
    const auto g0 = key_range(0, 12);
    const auto g1 = key_range(12, 24);
    const auto g2 = key_range(24, 36);
    const auto g3 = key_range(36, 48);
    ASSERT_NO_FATAL_FAILURE(seed(tablet_id, 2, key_range(0, 48)));

    // version 3: BEGIN; UPDATE c1 of g0; UPDATE c2 of g2 and g0; COMMIT;
    const int64_t txn_id = next_id();
    const auto stmt1 = statement_load_id(1);
    const auto stmt2 = statement_load_id(2);
    ASSERT_NO_FATAL_FAILURE(write_statement(tablet_id, txn_id, &stmt1, Write::kC1, {g0}));
    ASSERT_NO_FATAL_FAILURE(write_statement(tablet_id, txn_id, &stmt2, Write::kC2, {g2, g0}));
    ASSERT_NO_FATAL_FAILURE(expect_statement_shape(tablet_id, txn_id, stmt1, 1, 0));
    ASSERT_NO_FATAL_FAILURE(expect_statement_shape(tablet_id, txn_id, stmt2, 2, 0));
    ASSERT_OK(publish_statements(tablet_id, 3, txn_id, {stmt1, stmt2}).status());

    std::map<int, Row> expected;
    add_rows(&expected, g0, kNewC1, kNewC2);
    add_rows(&expected, g1, kSeedC1, kSeedC2);
    add_rows(&expected, g2, kSeedC1, kNewC2);
    add_rows(&expected, g3, kSeedC1, kSeedC2);
    expect_rows(tablet_id, 3, expected);

    // version 4: rebuild the primary index from the persisted metadata (what a CN restart does), then
    // write g0 again. An index rebuilt differently from what the publish applied would leave the old
    // rows of g0 live next to the new ones.
    const int64_t probe_txn_id = next_id();
    ASSERT_NO_FATAL_FAILURE(write_statement(tablet_id, probe_txn_id, nullptr, Write::kFullRow, {g0}));
    ASSERT_OK(publish_single_version(tablet_id, 4, probe_txn_id, /*rebuild_pindex=*/true).status());
    add_rows(&expected, g0, kSeedC1, kSeedC2);
    expect_rows(tablet_id, 4, expected);
}

// A statement that routes no row to this tablet still leaves an op_write here, with no segment. It
// takes an rssid slot of the merged rowset (get_rowset_id_step() reserves one) but no segment
// position, so the segments of every statement after it sit one position below their slot, and the
// rewrite of the last statement has to be placed by position.
TEST_P(LakeMultiStatementPartialUpdateTest, statement_without_rows_between_partial_updates) {
    const int64_t tablet_id = _tablet_metadata->id();
    const auto g0 = key_range(0, 12);
    const auto g1 = key_range(12, 24);
    const auto g2 = key_range(24, 36);
    const auto g3 = key_range(36, 48);
    ASSERT_NO_FATAL_FAILURE(seed(tablet_id, 2, key_range(0, 48)));

    // version 3: BEGIN; UPDATE c1 of g0 and g1; INSERT rows of other tablets only; UPDATE c2 of g2; COMMIT;
    const int64_t txn_id = next_id();
    const auto stmt1 = statement_load_id(1);
    const auto stmt2 = statement_load_id(2);
    const auto stmt3 = statement_load_id(3);
    ASSERT_NO_FATAL_FAILURE(write_statement(tablet_id, txn_id, &stmt1, Write::kC1, {g0, g1}));
    ASSERT_NO_FATAL_FAILURE(write_statement(tablet_id, txn_id, &stmt2, Write::kFullRow, {}));
    ASSERT_NO_FATAL_FAILURE(write_statement(tablet_id, txn_id, &stmt3, Write::kC2, {g2}));
    ASSERT_NO_FATAL_FAILURE(expect_statement_shape(tablet_id, txn_id, stmt1, 2, 0));
    ASSERT_NO_FATAL_FAILURE(expect_statement_shape(tablet_id, txn_id, stmt2, 0, 0));
    ASSERT_NO_FATAL_FAILURE(expect_statement_shape(tablet_id, txn_id, stmt3, 1, 0));
    ASSERT_OK(publish_statements(tablet_id, 3, txn_id, {stmt1, stmt2, stmt3}).status());

    std::map<int, Row> expected;
    add_rows(&expected, g0, kNewC1, kSeedC2);
    add_rows(&expected, g1, kNewC1, kSeedC2);
    add_rows(&expected, g2, kSeedC1, kNewC2);
    add_rows(&expected, g3, kSeedC1, kSeedC2);
    expect_rows(tablet_id, 3, expected);

    // version 4: rebuild the primary index from the persisted metadata, then write g2 again.
    const int64_t probe_txn_id = next_id();
    ASSERT_NO_FATAL_FAILURE(write_statement(tablet_id, probe_txn_id, nullptr, Write::kFullRow, {g2}));
    ASSERT_OK(publish_single_version(tablet_id, 4, probe_txn_id, /*rebuild_pindex=*/true).status());
    add_rows(&expected, g2, kSeedC1, kSeedC2);
    expect_rows(tablet_id, 4, expected);
}

INSTANTIATE_TEST_SUITE_P(LakeMultiStatementPartialUpdateTest, LakeMultiStatementPartialUpdateTest,
                         ::testing::Values(1, 4), [](const testing::TestParamInfo<int>& info) {
                             return info.param == 1 ? std::string("serial_rewrite") : std::string("parallel_rewrite");
                         });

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

>>>>>>> f409020 ([BugFix] Read a lake column-mode partial update's flat JSON config from the publish metadata (#85364))
} // namespace starrocks::lake
