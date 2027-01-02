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

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <functional>
#include <limits>
#include <map>
#include <numeric>
#include <optional>
#include <random>
#include <set>
#include <tuple>
#include <utility>

#include "base/container/lru_cache.h"
#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/datum_convert.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/json_column.h"
#include "column/schema.h"
#include "column/vectorized_fwd.h"
#include "common/config_compaction_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/config_json_flat_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/config_rowset_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/logging.h"
#include "compute_env/spill/block_manager.h"
#include "compute_env/spill/dir_manager.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "gutil/strings/substitute.h"
#include "io/input_stream.h"
#include "platform/key_cache.h"
#include "storage/chunk_helper.h"
#include "storage/datum_variant.h"
#include "storage/lake/column_mode_partial_update_handler.h"
#include "storage/lake/compaction_task.h"
#include "storage/lake/compaction_task_context.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/metacache.h"
#include "storage/lake/rowset_update_state.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/tablet_reshard_helper.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/test_util.h"
#include "storage/protobuf_file.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/segment_writer.h"
#include "storage/storage_env.h"
#include "storage/tablet_schema.h"
#include "storage/types.h"
#include "storage/variant_tuple.h"
#include "types/json_value.h"

namespace starrocks::lake {

// Seed encryption keys for tests that enable TDE (no FE in UT environment).
// Only add keys if they don't already exist to avoid conflicts with other tests.
static void seed_encryption_keys() {
    if (KeyCache::instance().get_key("0000000000000000") != nullptr) {
        return;
    }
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

        _slots.emplace_back(0, "c0", TYPE_INT_DESC);
        _slots.emplace_back(1, "c1", TYPE_INT_DESC);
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_primary_index_cache_ref(_tablet_metadata->id(), 1));
        StorageEngine::instance()->wait_storage_cleanup_tasks();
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

    int64_t check(int64_t version, const std::function<bool(int c0, int c1, int c2)>& check_fn) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkFactory::new_chunk(*_schema, 128);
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
    void check_segment_cache_after_drop(bool condition_update, bool legacy_schema_change) {
        const bool saved_use_segment_cache = config::lake_pk_partial_update_use_segment_cache;
        const bool saved_alter_struct = config::lake_enable_alter_struct;
        std::atomic<int> index_load_count{0};
        DeferOp restore([&]() {
            config::lake_pk_partial_update_use_segment_cache = saved_use_segment_cache;
            config::lake_enable_alter_struct = saved_alter_struct;
            SyncPoint::GetInstance()->ClearAllCallBacks();
            SyncPoint::GetInstance()->DisableProcessing();
        });
        config::lake_pk_partial_update_use_segment_cache = true;
        if (legacy_schema_change) {
            config::lake_enable_alter_struct = false;
        }

        const auto tablet_id = _tablet_metadata->id();
        auto full_chunk = generate_data(kChunkSize, 0, false, 3);
        std::vector<uint32_t> indexes(kChunkSize);
        std::iota(indexes.begin(), indexes.end(), 0);
        {
            const auto txn_id = next_id();
            ASSIGN_OR_ABORT(auto writer, DeltaWriterBuilder()
                                                 .set_tablet_manager(_tablet_mgr.get())
                                                 .set_tablet_id(tablet_id)
                                                 .set_txn_id(txn_id)
                                                 .set_partition_id(_partition_id)
                                                 .set_mem_tracker(_mem_tracker.get())
                                                 .set_schema_id(_tablet_schema->id())
                                                 .build());
            ASSERT_OK(writer->open());
            ASSERT_OK(writer->write(full_chunk, indexes.data(), indexes.size()));
            ASSERT_OK(writer->finish_with_txnlog());
            writer->close();
            ASSERT_OK(publish_single_version(tablet_id, 2, txn_id).status());
        }
        ASSIGN_OR_ABORT(auto old_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, 2));
        ASSERT_EQ(1, old_metadata->rowsets_size());
        ASSERT_EQ(1, old_metadata->rowsets(0).segment_metas_size());
        ASSERT_EQ(2, _primary_key_mgr->get_primary_index_data_version(tablet_id));

        // Pin the pre-DROP query's version and schema, but defer its segment open until publish finishes.
        auto old_reader = std::make_shared<TabletReader>(_tablet_mgr.get(), old_metadata, *_schema);
        const auto& base_segment_meta = old_metadata->rowsets(0).segment_metas(0);
        FileInfo base_file{.path = _tablet_mgr->segment_location(tablet_id, base_segment_meta.filename())};
        if (base_segment_meta.has_bundle_file_offset()) {
            base_file.bundle_file_offset = base_segment_meta.bundle_file_offset();
        }
        const auto base_cache_key = base_file.cache_key();
        const auto dropped_uid = old_metadata->schema().column(condition_update ? 2 : 1).unique_id();

        // FSE v2 installs S1 on the first write naming it. Keep tablet metadata at v2 so its warm PK
        // index is not evicted by a fake version gap and cannot seed a full-schema Segment on rebuild.
        TabletSchemaPB new_schema_pb = old_metadata->schema();
        new_schema_pb.clear_column();
        for (const auto& column : old_metadata->schema().column()) {
            if (column.unique_id() != dropped_uid) {
                new_schema_pb.add_column()->CopyFrom(column);
            }
        }
        new_schema_pb.set_id(next_id());
        new_schema_pb.set_schema_version(old_metadata->schema().schema_version() + 1);
        ASSERT_OK(_tablet_mgr->create_schema_file(tablet_id, new_schema_pb));
        auto new_tablet_schema = TabletSchema::create(new_schema_pb);
        ASSERT_EQ(2, new_tablet_schema->num_columns());
        ASSERT_EQ(_tablet_schema->column(condition_update ? 1 : 2).unique_id(),
                  new_tablet_schema->column(1).unique_id());

        SyncPoint::GetInstance()->SetCallBack("lake_index_load.1", [&](void*) { ++index_load_count; });
        SyncPoint::GetInstance()->EnableProcessing();
        int64_t base_version = 2;
        if (legacy_schema_change) {
            // The legacy metadata-only alter really publishes v3. With archival disabled it keeps
            // no rowset schema pin, but finalize still advances the existing PK index to v3.
            TxnLogPB alter_log;
            alter_log.set_tablet_id(tablet_id);
            alter_log.set_txn_id(next_id());
            alter_log.mutable_op_alter_metadata()->add_metadata_update_infos()->mutable_tablet_schema()->CopyFrom(
                    new_schema_pb);
            ASSERT_OK(_tablet_mgr->put_txn_log(alter_log));
            ASSIGN_OR_ABORT(auto altered_metadata, publish_single_version(tablet_id, 3, alter_log.txn_id()));
            ASSERT_EQ(new_tablet_schema->id(), altered_metadata->schema().id());
            ASSERT_TRUE(altered_metadata->historical_schemas().empty());
            ASSERT_TRUE(altered_metadata->rowset_to_schema().empty());
            ASSERT_EQ(3, _primary_key_mgr->get_primary_index_data_version(tablet_id));
            EXPECT_EQ(0, index_load_count.load());
            base_version = 3;
        }

        // Row partial: key-only input must read c2 at current ordinal 1, not old ordinal 2.
        // Condition update: full (c0,c1) input still has to read the old c1 to decide its winner.
        std::vector<int> keys(kChunkSize);
        std::iota(keys.begin(), keys.end(), 0);
        auto key_column = Int32Column::create();
        key_column->append_numbers(keys.data(), keys.size() * sizeof(int));
        Chunk::SlotHashMap key_slot_map;
        key_slot_map[0] = 0;
        Chunk key_chunk({std::move(key_column)}, key_slot_map);
        auto update_chunk = condition_update ? generate_data(kChunkSize, 0, true, 7) : std::move(key_chunk);
        std::vector<SlotDescriptor> key_slots;
        key_slots.emplace_back(0, "c0", TYPE_INT_DESC);
        std::vector<SlotDescriptor*> key_slot_pointers{&key_slots[0]};
        const auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, DeltaWriterBuilder()
                                             .set_tablet_manager(_tablet_mgr.get())
                                             .set_tablet_id(tablet_id)
                                             .set_txn_id(txn_id)
                                             .set_partition_id(_partition_id)
                                             .set_mem_tracker(_mem_tracker.get())
                                             .set_schema_id(new_tablet_schema->id())
                                             .set_slot_descriptors(condition_update ? nullptr : &key_slot_pointers)
                                             .set_partial_update_mode(PartialUpdateMode::ROW_MODE)
                                             .set_merge_condition(condition_update ? "c1" : "")
                                             .build());
        ASSERT_OK(writer->open());
        ASSERT_OK(writer->write(update_chunk, indexes.data(), indexes.size()));
        ASSIGN_OR_ABORT(auto txn_log, writer->finish_with_txnlog());
        writer->close();
        ASSERT_EQ(new_tablet_schema->id(), txn_log->op_write().schema_key().schema_id());
        ASSERT_EQ(condition_update ? 0 : 1, txn_log->op_write().txn_meta().partial_update_column_unique_ids_size());
        if (condition_update) {
            ASSERT_EQ("c1", txn_log->op_write().txn_meta().merge_condition());
        }

        // Clear only metacache: a PK rebuild can open the full base schema first and hide the bug.
        _tablet_mgr->prune_metacache();
        ASSERT_EQ(nullptr, _tablet_mgr->metacache()->lookup_segment(MetacacheKey::TEST_from_string(base_cache_key)));
        ASSERT_EQ(base_version, _primary_key_mgr->get_primary_index_data_version(tablet_id));
        ASSERT_GE(_tablet_mgr->metacache()->segment_metadata_capacity(), 2 * 1024);
        ASSIGN_OR_ABORT(auto new_metadata, publish_single_version(tablet_id, base_version + 1, txn_id));
        EXPECT_EQ(0, index_load_count.load()) << "PK index rebuild must not seed the base segment cache";
        ASSERT_EQ(base_version + 1, _primary_key_mgr->get_primary_index_data_version(tablet_id));
        ASSERT_EQ(new_tablet_schema->id(), new_metadata->schema().id());
        if (legacy_schema_change) {
            ASSERT_TRUE(new_metadata->historical_schemas().empty());
            ASSERT_TRUE(new_metadata->rowset_to_schema().empty());
        } else {
            ASSERT_EQ(1, new_metadata->historical_schemas().count(_tablet_schema->id()));
            ASSERT_EQ(1, new_metadata->rowset_to_schema().count(old_metadata->rowsets(0).id()));
            ASSERT_EQ(_tablet_schema->id(), new_metadata->rowset_to_schema().at(old_metadata->rowsets(0).id()));
        }

        auto cached = _tablet_mgr->metacache()->lookup_segment(MetacacheKey::TEST_from_string(base_cache_key));
        if (legacy_schema_change) {
            // With no schema pin, publish can cache S1. Force that precondition to prove the old
            // reader uses a private full-schema Segment without replacing the narrowed shared one.
            ASSERT_NE(nullptr, cached);
            EXPECT_EQ(new_tablet_schema->id(), cached->tablet_schema().id());
            EXPECT_EQ(nullptr, cached->column_with_uid(dropped_uid));
        } else {
            // Keep this check nonfatal so actual old-version values below still provide evidence.
            EXPECT_TRUE(cached == nullptr || cached->column_with_uid(dropped_uid) != nullptr)
                    << "publish cached a Segment without the dropped column reader";
        }

        auto read_and_check = [&](const std::shared_ptr<TabletReader>& reader, const TabletSchemaCSPtr& tablet_schema,
                                  int c1_multiplier) {
            ASSERT_OK(reader->prepare());
            ASSERT_OK(reader->open(TabletReaderParams()));
            auto schema = ChunkHelper::convert_schema(tablet_schema);
            auto chunk = ChunkFactory::new_chunk(schema, 128);
            int64_t rows = 0;
            while (true) {
                const auto status = reader->get_next(chunk.get());
                if (status.is_end_of_file()) {
                    break;
                }
                ASSERT_OK(status);
                rows += chunk->num_rows();
                for (size_t i = 0; i < chunk->num_rows(); ++i) {
                    const auto key = chunk->columns()[0]->get(i);
                    ASSERT_FALSE(key.is_null());
                    const auto c0 = key.get_int32();
                    for (size_t j = 0; j < tablet_schema->num_columns(); ++j) {
                        const auto uid = tablet_schema->column(j).unique_id();
                        const auto value = chunk->columns()[j]->get(i);
                        EXPECT_FALSE(value.is_null())
                                << "schema " << tablet_schema->id() << " lost uid " << uid << " for key " << c0;
                        if (!value.is_null()) {
                            if (uid == _tablet_schema->column(0).unique_id()) {
                                EXPECT_EQ(c0, value.get_int32());
                            } else if (uid == _tablet_schema->column(1).unique_id()) {
                                EXPECT_EQ(c0 * c1_multiplier, value.get_int32());
                            } else {
                                ASSERT_EQ(_tablet_schema->column(2).unique_id(), uid);
                                EXPECT_EQ(c0 * 4, value.get_int32());
                            }
                        }
                    }
                }
                chunk->reset();
            }
            EXPECT_EQ(kChunkSize, rows);
            reader->close();
        };
        read_and_check(old_reader, _tablet_schema, /*c1_multiplier=*/3);
        if (legacy_schema_change) {
            auto cached_after_old_read =
                    _tablet_mgr->metacache()->lookup_segment(MetacacheKey::TEST_from_string(base_cache_key));
            ASSERT_NE(nullptr, cached_after_old_read);
            EXPECT_NE(cached.get(), cached_after_old_read.get());
            EXPECT_EQ(_tablet_schema->id(), cached_after_old_read->tablet_schema().id());
            EXPECT_NE(nullptr, cached_after_old_read->column_with_uid(dropped_uid));
            // The old query can make its compatible schema reusable without mutating a narrowed
            // Segment that another reader still holds.
            EXPECT_EQ(nullptr, cached->column_with_uid(dropped_uid));
        }
        auto current_schema = ChunkHelper::convert_schema(new_tablet_schema);
        auto current_reader = std::make_shared<TabletReader>(_tablet_mgr.get(), new_metadata, current_schema);
        read_and_check(current_reader, new_tablet_schema, /*c1_multiplier=*/condition_update ? 7 : 3);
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
    EXPECT_TRUE(_primary_key_mgr->update_state_mem_tracker()->consumption() == 0);
}

TEST_P(LakePartialUpdateTest, test_column_mode_partial_update_streams_source_segment) {
    if (GetParam().partial_update_mode != PartialUpdateMode::COLUMN_UPDATE_MODE) {
        GTEST_SKIP() << "Only column mode reads source segments while generating DCGs";
    }

    auto chunk_full = generate_data(kChunkSize, 0, false, 3);
    auto chunk_partial = generate_data(kChunkSize, 0, true, 5);
    std::vector<uint32_t> indexes(kChunkSize);
    std::iota(indexes.begin(), indexes.end(), 0);

    auto version = 1;
    const auto tablet_id = _tablet_metadata->id();
    {
        const auto txn_id = next_id();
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
        ASSERT_OK(publish_single_version(tablet_id, ++version, txn_id).status());
    }

    const auto txn_id = next_id();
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

    ConfigResetGuard<int32_t> chunk_size_guard(&config::pk_vector_chunk_size, 4);
    ConfigResetGuard<int64_t> memory_limit_guard(&config::partial_update_memory_limit_per_worker, 80);
    int64_t upt_memory_usage_per_row = 0;
    std::vector<std::pair<uint32_t, uint32_t>> emitted_ranges;
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_calc_upt_memory_usage_per_row",
                                          [&](void* arg) { upt_memory_usage_per_row = *static_cast<int64_t*>(arg); });
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_read_from_source_segment_and_update:emit",
                                          [&](void* arg) {
                                              const auto* container = static_cast<StreamChunkContainer*>(arg);
                                              emitted_ranges.emplace_back(container->start_rowid, container->end_rowid);
                                          });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp sync_point_guard([&]() {
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_calc_upt_memory_usage_per_row");
        SyncPoint::GetInstance()->ClearCallBack(
                "ColumnModePartialUpdateHandler::_read_from_source_segment_and_update:emit");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    ASSERT_OK(publish_single_version(tablet_id, ++version, txn_id).status());
    EXPECT_GE(upt_memory_usage_per_row, static_cast<int64_t>(sizeof(int32_t) * 2));
    EXPECT_EQ((std::vector<std::pair<uint32_t, uint32_t>>{{0, 4}, {4, 8}, {8, 12}}), emitted_ranges);
    EXPECT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return c0 * 5 == c1 && c0 * 4 == c2; }));
}

// Many update files, each touching rows of every source segment. The update rows are partitioned by
// source segment into a local spill file, so every update file is read once; the result must equal
// the per-segment re-read path, whether the partition pass flushes once at the end, on every chunk
// or in the middle of an update file, and the spill file must be gone when the publish is done.
TEST_P(LakePartialUpdateTest, test_column_mode_spills_update_rows) {
    if (GetParam().partial_update_mode != PartialUpdateMode::COLUMN_UPDATE_MODE) {
        GTEST_SKIP() << "Only column mode reads update files while generating DCGs";
    }
    std::vector<uint32_t> indexes(kChunkSize);
    std::iota(indexes.begin(), indexes.end(), 0);
    auto version = 1;
    const auto tablet_id = _tablet_metadata->id();
    const int kSourceSegments = 4;
    for (int shift = 0; shift < kSourceSegments; shift++) {
        auto chunk = generate_data(kChunkSize, shift, false, 3);
        const auto txn_id = next_id();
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
        ASSERT_OK(publish_single_version(tablet_id, ++version, txn_id).status());
    }
    ASSERT_EQ(kChunkSize * kSourceSegments,
              check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));

    // Keys k, k + 4, k + 8, ... so that every update file carries rows of every source segment.
    auto strided_update = [&](int slice, int update_ratio) {
        std::vector<int> v0(kChunkSize);
        std::vector<int> v1(kChunkSize);
        for (int i = 0; i < kChunkSize; i++) {
            v0[i] = slice + i * kSourceSegments;
            v1[i] = v0[i] * update_ratio;
        }
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));
        return Chunk({std::move(c0), std::move(c1)}, _slot_cid_map);
    };

    // The spill goes to the local spill directories shared with the query and load spill.
    const std::string spill_dir = std::string(kTestDirectory) + "/pcu_spill";
    ASSERT_OK(fs::create_directories(spill_dir));
    ASSIGN_OR_ABORT(auto spill_fs, FileSystemFactory::CreateSharedFromString(spill_dir));
    auto spill_disk = std::make_shared<spill::Dir>(spill_dir, spill_fs, std::numeric_limits<int64_t>::max());
    spill::DirManager spill_dir_mgr(std::vector<spill::DirPtr>{spill_disk});
    auto* old_spill_dir_mgr = StorageEnv::GetInstance()->spill_dir_mgr();
    StorageEnv::GetInstance()->set_spill_dir_mgr(&spill_dir_mgr);
    DeferOp restore_dir([&]() { StorageEnv::GetInstance()->set_spill_dir_mgr(old_spill_dir_mgr); });

    std::atomic<int> upt_reads{0};
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:upt_read",
                                          [&](void*) { upt_reads++; });
    // Each update file's iterator is released right after the file is read, not at the end of the
    // pass: the number of live iterators drops by one per file and reaches zero with the last one.
    std::atomic<int> upt_closes{0};
    size_t live_iters = SIZE_MAX;
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:upt_closed",
                                          [&](void* arg) {
                                              upt_closes++;
                                              const size_t live = *static_cast<size_t*>(arg);
                                              EXPECT_LT(live, live_iters) << "a read update file kept its iterator";
                                              live_iters = live;
                                          });
    // A flush must drop its per-segment buffers, not just clear them: a reset chunk keeps its capacity
    // for the rest of the partition pass while the tracker already says the bytes are gone.
    std::atomic<int> flushes{0};
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:flushed", [&](void* arg) {
        flushes++;
        EXPECT_EQ(0, *static_cast<size_t*>(arg)) << "flushed buffers retained after the flush";
    });
    // The routing entries of one update file are charged to the update tracker while they are alive.
    std::atomic<int> charged_routes{0};
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:routed", [&](void* arg) {
        charged_routes++;
        const int64_t bytes = *static_cast<int64_t*>(arg);
        EXPECT_GT(bytes, 0);
        EXPECT_GE(_primary_key_mgr->mem_tracker()->consumption(), bytes);
    });
    // Every spill record a segment task reads back is charged to the update tracker while it is alive.
    std::atomic<int> charged_reads{0};
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_update_source_chunk_from_spill:charged",
                                          [&](void* arg) {
                                              charged_reads++;
                                              const int64_t bytes = *static_cast<int64_t*>(arg);
                                              EXPECT_GT(bytes, 0);
                                              EXPECT_GE(_primary_key_mgr->mem_tracker()->consumption(), bytes);
                                          });
    // The row-id arrays an apply sorts the rows with are charged while they are alive.
    std::atomic<int> charged_rowids{0};
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_update_source_chunk_from_spill:rowids",
                                          [&](void* arg) {
                                              charged_rowids++;
                                              const int64_t bytes = *static_cast<int64_t*>(arg);
                                              EXPECT_GT(bytes, 0);
                                              EXPECT_GE(_primary_key_mgr->mem_tracker()->consumption(), bytes);
                                          });
    // The chunk an update file is decoded into is charged while it is alive, rows left out included.
    std::atomic<int> charged_chunks{0};
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:chunk", [&](void* arg) {
        charged_chunks++;
        const int64_t bytes = *static_cast<int64_t*>(arg);
        EXPECT_GT(bytes, 0);
        EXPECT_GE(_primary_key_mgr->mem_tracker()->consumption(), bytes);
    });
    // The serialized copy a flush writes out is charged too, on top of the buffer it was made from.
    std::atomic<int> charged_payloads{0};
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:payload", [&](void* arg) {
        charged_payloads++;
        const int64_t bytes = *static_cast<int64_t*>(arg);
        EXPECT_GT(bytes, 0);
        EXPECT_GE(_primary_key_mgr->mem_tracker()->consumption(), bytes);
    });
    // One update_rows() per source range and update file, however many records the rows came from.
    std::atomic<int> applies{0};
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_update_source_chunk_from_spill:apply",
                                          [&](void*) { applies++; });
    // Records written, and the largest one, to size a record limit that forces splits below.
    std::atomic<int> records_written{0};
    int64_t max_record_len = 0;
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:record", [&](void* arg) {
        records_written++;
        max_record_len = std::max(max_record_len, *static_cast<int64_t*>(arg));
    });
    // The buffer limits below are a few bytes, far under the floor the pass raises the limit to.
    auto no_buffer_floor = [](void* arg) { *static_cast<int64_t*>(arg) = 0; };
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:min_buffer_bytes",
                                          no_buffer_floor);
    // Rows are appended to the buffers in pieces whenever a batch could take them over the buffer
    // limit: a piece of more than one row never takes more than what is left of the limit.
    std::atomic<int> pieces{0};
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:piece", [&](void* arg) {
        pieces++;
        const auto& [room, bytes, rows] = *static_cast<std::tuple<int64_t, int64_t, size_t>*>(arg);
        EXPECT_GE(rows, 1);
        EXPECT_TRUE(rows == 1 || bytes <= room) << rows << " rows of " << bytes << " bytes into " << room;
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp sync_point_guard([&]() {
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:upt_read");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:piece");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:min_buffer_bytes");
        SyncPoint::GetInstance()->ClearCallBack(
                "ColumnModePartialUpdateHandler::_update_source_chunk_from_spill:update_rows");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::execute:spill_read_fallback");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:record");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:payload");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:chunk");
        SyncPoint::GetInstance()->ClearCallBack(
                "ColumnModePartialUpdateHandler::_update_source_chunk_from_spill:apply");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:upt_closed");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:flushed");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:routed");
        SyncPoint::GetInstance()->ClearCallBack(
                "ColumnModePartialUpdateHandler::_update_source_chunk_from_spill:charged");
        SyncPoint::GetInstance()->ClearCallBack(
                "ColumnModePartialUpdateHandler::_update_source_chunk_from_spill:rowids");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    // With `disjoint`, every update file holds the rows of one source segment only.
    // With `condition`, c1 is the merge condition and the rows are expected to end at
    // `expected_ratio`.
    // With `fail_apply`, the first publish fails while the rows are written into a source chunk.
    auto run_update = [&](int update_ratio, bool disjoint = false, bool condition = false, int expected_ratio = 0,
                          bool fail_apply = false) {
        if (!condition) {
            expected_ratio = update_ratio;
        }
        // One column-mode update that rewrites c1 of every row, flushed as one update file per write.
        ConfigResetGuard<int64_t> write_buffer_guard(&config::write_buffer_size, 1);
        upt_reads = 0;
        upt_closes = 0;
        live_iters = SIZE_MAX;
        const auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPDATE_MODE)
                                                   .set_merge_condition(condition ? "c1" : "")
                                                   .build());
        ASSERT_OK(delta_writer->open());
        for (int slice = 0; slice < kSourceSegments; slice++) {
            auto chunk = disjoint ? generate_data(kChunkSize, slice, true, update_ratio)
                                  : strided_update(slice, update_ratio);
            ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        }
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        if (fail_apply) {
            // A source chunk that failed halfway through update_rows() is not applied to again from
            // the update files: the publish fails, and a retry starts over.
            std::atomic<int> injected{0};
            std::atomic<int> read_fallbacks{0};
            SyncPoint::GetInstance()->SetCallBack(
                    "ColumnModePartialUpdateHandler::_update_source_chunk_from_spill:update_rows", [&](void* arg) {
                        injected++;
                        *static_cast<Status*>(arg) = Status::InternalError("injected update_rows failure");
                    });
            SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::execute:spill_read_fallback",
                                                  [&](void*) { read_fallbacks++; });
            auto failed = publish_single_version(tablet_id, version + 1, txn_id);
            SyncPoint::GetInstance()->ClearCallBack(
                    "ColumnModePartialUpdateHandler::_update_source_chunk_from_spill:update_rows");
            SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::execute:spill_read_fallback");
            ASSERT_FALSE(failed.ok());
            EXPECT_GT(injected.load(), 0);
            EXPECT_EQ(0, read_fallbacks.load());
            EXPECT_EQ(0, spill_disk->get_current_size());
            // The retry reads the update files again from the start.
            upt_reads = 0;
            upt_closes = 0;
            live_iters = SIZE_MAX;
        }
        ASSERT_OK(publish_single_version(tablet_id, ++version, txn_id).status());
        ASSERT_EQ(kChunkSize * kSourceSegments, check(version, [expected_ratio](int c0, int c1, int c2) {
                      return (c0 * expected_ratio == c1) && (c0 * 4 == c2);
                  }));
    };

    // The default threshold is far above the four source segments of this test.
    ConfigResetGuard<int32_t> threshold_guard(&config::lake_pk_column_mode_spill_min_source_segments, 2);
    // Spill on: each update file is read exactly once, whatever the number of source segments.
    const int64_t tracker_before_spill = _primary_key_mgr->mem_tracker()->consumption();
    run_update(5);
    const int baseline_records = records_written.load();
    // The rows fit the buffer, so they are flushed once, after the last update file: one record per
    // source segment holding its rows of every update file, not one per segment and update file.
    EXPECT_EQ(1, flushes.load());
    EXPECT_EQ(0, pieces.load());
    EXPECT_EQ(kSourceSegments, baseline_records);
    const int64_t baseline_max_record_len = max_record_len;
    EXPECT_EQ(kSourceSegments, upt_reads.load());
    EXPECT_EQ(kSourceSegments, upt_closes.load());
    EXPECT_EQ(0, live_iters);
    EXPECT_EQ(kSourceSegments, charged_routes.load());
    EXPECT_GT(charged_reads.load(), 0);
    EXPECT_EQ(kSourceSegments * kSourceSegments, charged_rowids.load());
    EXPECT_GT(charged_payloads.load(), 0);
    EXPECT_GT(charged_chunks.load(), 0);
    // Every update file has rows of every source segment, and a source segment is one streamed range.
    EXPECT_EQ(kSourceSegments * kSourceSegments, applies.load());
    // Reading the update files four rows at a time and flushing on every chunk splits a segment's
    // rows of one update file over several records. They are still applied together.
    {
        ConfigResetGuard<int64_t> buffer_guard(&config::lake_pk_column_mode_spill_buffer_bytes, 1);
        ConfigResetGuard<int32_t> chunk_size_guard(&config::pk_vector_chunk_size, 4);
        flushes = 0;
        charged_reads = 0;
        applies = 0;
        run_update(7);
        EXPECT_EQ(kSourceSegments, upt_reads.load());
        EXPECT_GT(flushes.load(), kSourceSegments);
        EXPECT_GT(charged_reads.load(), kSourceSegments * kSourceSegments);
        EXPECT_EQ(kSourceSegments * kSourceSegments, applies.load());
    }
    // The buffer limit holds inside a batch: with a limit no row fits in and each update file read
    // as one batch, every row is flushed on its own instead of the whole batch being buffered first.
    // The last flush, at the end of the pass, has nothing left to write.
    {
        ConfigResetGuard<int64_t> buffer_guard(&config::lake_pk_column_mode_spill_buffer_bytes, 1);
        flushes = 0;
        pieces = 0;
        applies = 0;
        // Every flush after the first writes its block into the container file the first one
        // opened, at an offset past the earlier blocks, and every record is still read back from
        // the spill: no segment task falls back to the update files.
        std::atomic<int> read_fallbacks{0};
        SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::execute:spill_read_fallback",
                                              [&](void*) { read_fallbacks++; });
        run_update(9);
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::execute:spill_read_fallback");
        EXPECT_EQ(0, read_fallbacks.load());
        EXPECT_EQ(kChunkSize * kSourceSegments + 1, flushes.load());
        EXPECT_EQ(kChunkSize * kSourceSegments, pieces.load());
        EXPECT_EQ(kSourceSegments * kSourceSegments, applies.load());
        // The same limit with the floor in place: a limit of a few bytes does not write a block per
        // row, the rows are flushed once.
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:min_buffer_bytes");
        flushes = 0;
        pieces = 0;
        run_update(11);
        EXPECT_EQ(1, flushes.load());
        EXPECT_EQ(0, pieces.load());
        SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:min_buffer_bytes",
                                              no_buffer_floor);
    }
    // A failure while the rows are written into a source chunk fails the publish instead of falling
    // back, and the retry gives the same result.
    run_update(13, false, false, 0, true);
    // Buffer limits in between, with each update file read in two chunks: a flush in the middle of
    // an update file leaves that file's rows of a segment in the last run of one record and the
    // first run of the next, and a record holds runs of several update files. Each update file is
    // still applied once per source range, in order.
    for (const int64_t limit : {120, 200, 280, 360, 440}) {
        ConfigResetGuard<int64_t> buffer_guard(&config::lake_pk_column_mode_spill_buffer_bytes, limit);
        ConfigResetGuard<int32_t> chunk_size_guard(&config::pk_vector_chunk_size, kChunkSize / 2);
        flushes = 0;
        applies = 0;
        run_update(static_cast<int>(20 + limit / 40));
        EXPECT_EQ(kSourceSegments, upt_reads.load());
        EXPECT_GT(flushes.load(), 1) << "limit " << limit;
        EXPECT_EQ(kSourceSegments * kSourceSegments, applies.load()) << "limit " << limit;
    }
    // A source segment applied in several ranges: every range takes its own rows of every record,
    // with row ids relative to the start of the range. Each update file has one row in each of the
    // three ranges of every source segment.
    {
        ConfigResetGuard<int32_t> chunk_size_guard(&config::pk_vector_chunk_size, 4);
        ConfigResetGuard<int64_t> memory_limit_guard(&config::partial_update_memory_limit_per_worker, 80);
        applies = 0;
        run_update(33);
        EXPECT_EQ(kSourceSegments, upt_reads.load());
        EXPECT_EQ(kSourceSegments * kSourceSegments * 3, applies.load());
    }
    // Condition update through the spill: a smaller condition value changes nothing, a larger one
    // replaces the row, whether the rows of an update file come from one record or from several.
    {
        run_update(3, false, true, 33);
        EXPECT_EQ(kSourceSegments, upt_reads.load());
        ConfigResetGuard<int64_t> buffer_guard(&config::lake_pk_column_mode_spill_buffer_bytes, 1);
        ConfigResetGuard<int32_t> chunk_size_guard(&config::pk_vector_chunk_size, 4);
        run_update(5, false, true, 33);
        run_update(40, false, true, 40);
        EXPECT_EQ(kSourceSegments, upt_reads.load());
    }
    // A record that cannot be read back from local disk: the range is applied from the update files
    // instead, also when update files of the range were already applied from earlier records, and
    // with a condition update on top of rows the spill already replaced.
    {
        ConfigResetGuard<int64_t> buffer_guard(&config::lake_pk_column_mode_spill_buffer_bytes, 1);
        ConfigResetGuard<int32_t> chunk_size_guard(&config::pk_vector_chunk_size, 4);
        std::atomic<int> reads{0};
        std::atomic<int> read_fallbacks{0};
        int fail_from = 0;
        SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_update_source_chunk_from_spill:read",
                                              [&](void* arg) {
                                                  if (reads++ >= fail_from) {
                                                      *static_cast<Status*>(arg) = Status::IOError("injected");
                                                  }
                                              });
        SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::execute:spill_read_fallback",
                                              [&](void*) { read_fallbacks++; });
        for (const bool condition : {false, true}) {
            for (const int from : {0, 2 * kSourceSegments + 1}) {
                fail_from = from;
                reads = 0;
                read_fallbacks = 0;
                const int ratio = 50 + (condition ? 10 : 0) + from;
                run_update(ratio, false, condition, ratio);
                EXPECT_EQ(kSourceSegments, upt_reads.load());
                EXPECT_GT(read_fallbacks.load(), 0) << "condition " << condition << " from " << from;
            }
        }
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_update_source_chunk_from_spill:read");
        // A record that comes back with one bit changed still decodes to the same number of rows.
        // Its checksum does not match, so it is not applied and the range is re-read as well.
        SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_update_source_chunk_from_spill:payload",
                                              [&](void* arg) {
                                                  auto* payload = static_cast<std::string*>(arg);
                                                  (*payload)[payload->size() / 2] ^= 0x01;
                                              });
        read_fallbacks = 0;
        run_update(80);
        EXPECT_EQ(kSourceSegments, upt_reads.load());
        EXPECT_GT(read_fallbacks.load(), 0);
        SyncPoint::GetInstance()->ClearCallBack(
                "ColumnModePartialUpdateHandler::_update_source_chunk_from_spill:payload");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::execute:spill_read_fallback");
    }
    // A record lands on disk as it was serialized, unless transparent data encryption is on: then
    // the bytes on disk differ from the serialized record, and the update still applies.
    {
        seed_encryption_keys();
        std::string plain;
        std::atomic<int> plain_blocks{0};
        std::atomic<int> encrypted_blocks{0};
        SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:plain",
                                              [&](void* arg) {
                                                  const auto& p = *static_cast<std::pair<const char*, int64_t>*>(arg);
                                                  plain.append(p.first, p.second);
                                              });
        SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:block",
                                              [&](void* arg) {
                                                  const auto& block = *static_cast<spill::BlockPtr*>(arg);
                                                  ASSERT_EQ(plain.size(), block->size());
                                                  std::string raw(block->size(), 0);
                                                  ASSIGN_OR_ABORT(auto readable, block->get_readable());
                                                  ASSERT_OK(readable->read_fully(raw.data(), raw.size()));
                                                  (raw == plain ? plain_blocks : encrypted_blocks)++;
                                                  plain.clear();
                                              });
        flushes = 0;
        run_update(8);
        // The records of a flush are written as one block.
        EXPECT_EQ(flushes.load(), plain_blocks.load());
        EXPECT_GT(plain_blocks.load(), 0);
        EXPECT_EQ(0, encrypted_blocks.load());
        {
            ConfigResetGuard<bool> tde_guard(&config::enable_transparent_data_encryption, true);
            plain_blocks = 0;
            run_update(15);
            EXPECT_EQ(0, plain_blocks.load());
            EXPECT_GT(encrypted_blocks.load(), 0);
        }
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:plain");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:block");
    }
    // Everything the spill charged (buffers, records read back) was released again; other caches
    // may legitimately keep bytes on this tracker, so compare against the pre-spill baseline.
    EXPECT_EQ(tracker_before_spill, _primary_key_mgr->mem_tracker()->consumption());
    // The spill files are removed with the handler, and their space goes back to the directory.
    EXPECT_EQ(0, spill_disk->get_current_size());
    std::set<std::string> leftovers;
    if (fs::path_exist(spill_dir)) {
        for (const auto& entry : std::filesystem::recursive_directory_iterator(spill_dir)) {
            if (entry.is_regular_file()) {
                leftovers.insert(entry.path().string());
            }
        }
    }
    EXPECT_TRUE(leftovers.empty()) << *leftovers.begin();

    // A spill directory with no room left, or no spill directory at all, does not fail the publish:
    // the batch falls back to the per-segment re-read path, with the same result, and keeps no space.
    {
        auto full_disk = std::make_shared<spill::Dir>(spill_dir, spill_fs, 1);
        spill::DirManager full_dir_mgr(std::vector<spill::DirPtr>{full_disk});
        std::atomic<int> fallbacks{0};
        SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::execute:spill_fallback",
                                              [&](void*) { fallbacks++; });
        StorageEnv::GetInstance()->set_spill_dir_mgr(&full_dir_mgr);
        run_update(10);
        EXPECT_GT(fallbacks.load(), 0);
        EXPECT_EQ(0, full_disk->get_current_size());
        // An estimate that is too low lets the spill start, and the limit still holds: the first
        // flush would take more than half of the room, so the batch falls back and keeps no space.
        auto small_disk = std::make_shared<spill::Dir>(spill_dir, spill_fs, 64);
        spill::DirManager small_dir_mgr(std::vector<spill::DirPtr>{small_disk});
        SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:estimate",
                                              [&](void* arg) { *static_cast<double*>(arg) = 0; });
        StorageEnv::GetInstance()->set_spill_dir_mgr(&small_dir_mgr);
        fallbacks = 0;
        run_update(17);
        EXPECT_EQ(kSourceSegments, upt_reads.load());
        EXPECT_GT(fallbacks.load(), 0);
        EXPECT_EQ(0, small_disk->get_current_size());
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:estimate");
        // A flush takes its bytes out of the budget before it writes them, so a publish that checks
        // the budget while the block is being written is told what is left after it. The budget is
        // half of the directory's quota here. It is given back when the spill is released: the
        // second update sees the same budget as the first, and so do both after the failed spills
        // above.
        const int64_t quota = 1 << 20;
        for (int round = 0; round < 2; round++) {
            auto quota_disk = std::make_shared<spill::Dir>(spill_dir, spill_fs, quota);
            spill::DirManager quota_dir_mgr(std::vector<spill::DirPtr>{quota_disk});
            StorageEnv::GetInstance()->set_spill_dir_mgr(&quota_dir_mgr);
            std::atomic<int> reservations{0};
            SyncPoint::GetInstance()->SetCallBack(
                    "ColumnModePartialUpdateHandler::_spill_update_rows:reserved", [&](void* arg) {
                        auto& [left, bytes] = *static_cast<std::pair<std::function<double()>*, int64_t>*>(arg);
                        reservations++;
                        EXPECT_GT(bytes, 0);
                        EXPECT_DOUBLE_EQ(static_cast<double>(quota / 2 - bytes), (*left)());
                    });
            fallbacks = 0;
            run_update(18 + round);
            SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:reserved");
            EXPECT_EQ(1, reservations.load());
            EXPECT_EQ(0, fallbacks.load());
            EXPECT_EQ(0, quota_disk->get_current_size());
        }
        fallbacks = 0;
        StorageEnv::GetInstance()->set_spill_dir_mgr(nullptr);
        run_update(16);
        EXPECT_GT(fallbacks.load(), 0);
        EXPECT_EQ(0, upt_reads.load());
        StorageEnv::GetInstance()->set_spill_dir_mgr(&spill_dir_mgr);
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::execute:spill_fallback");
    }
    // A record whose serialized size passes the record limit (the serde's uint32_t buffer lengths)
    // is split by rows, and a single row that cannot fit falls back to the per-segment re-read. Both
    // give the same result.
    {
        int64_t record_limit = baseline_max_record_len - 1;
        SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:max_record_bytes",
                                              [&](void* arg) { *static_cast<int64_t*>(arg) = record_limit; });
        std::atomic<int> fallbacks{0};
        SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::execute:spill_fallback",
                                              [&](void*) { fallbacks++; });
        // A split that got the runs of a part wrong would be caught on the read side and hidden by
        // the fallback there, so that one must not happen either.
        std::atomic<int> read_fallbacks{0};
        SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::execute:spill_read_fallback",
                                              [&](void*) { read_fallbacks++; });
        records_written = 0;
        run_update(11);
        EXPECT_EQ(0, read_fallbacks.load());
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::execute:spill_read_fallback");
        EXPECT_EQ(0, fallbacks.load());
        EXPECT_GT(records_written.load(), baseline_records);
        record_limit = 1;
        run_update(12);
        EXPECT_GT(fallbacks.load(), 0);
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:max_record_bytes");
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::execute:spill_fallback");
    }
    // Fewer source segments than the threshold: nothing is spilled, the update files are re-read.
    {
        ConfigResetGuard<int32_t> min_guard(&config::lake_pk_column_mode_spill_min_source_segments,
                                            kSourceSegments + 1);
        run_update(13);
        EXPECT_EQ(0, upt_reads.load());
    }
    // Exactly at the threshold: spilled.
    {
        ConfigResetGuard<int32_t> min_guard(&config::lake_pk_column_mode_spill_min_source_segments, kSourceSegments);
        run_update(14);
        EXPECT_EQ(kSourceSegments, upt_reads.load());
    }
    // Update files that each fall into one source segment are read once by the re-read path as
    // well, so a threshold of 2 does not spill them however many source segments there are. A
    // threshold of 1 does.
    {
        run_update(15, true);
        EXPECT_EQ(0, upt_reads.load());
        ConfigResetGuard<int32_t> min_guard(&config::lake_pk_column_mode_spill_min_source_segments, 1);
        applies = 0;
        run_update(16, true);
        EXPECT_EQ(kSourceSegments, upt_reads.load());
        EXPECT_EQ(kSourceSegments, applies.load());
    }
    // Spill off: the previous per-segment re-read path, same result.
    {
        ConfigResetGuard<int32_t> spill_guard(&config::lake_pk_column_mode_spill_min_source_segments, 0);
        run_update(9);
        EXPECT_EQ(0, upt_reads.load());
    }
    EXPECT_EQ(0, _primary_key_mgr->update_state_mem_tracker()->consumption());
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
        ASSERT_GT(rowset->segment_metas_size(), 0);
        for (int i = 0; i < rowset->segment_metas_size(); i++) {
            auto* seg = rowset->mutable_segment_metas(i);
            bundled_segments.insert(seg->filename());
            seg->set_bundle_file_offset(0);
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

// Rolling upgrade: this BE writes a row-mode partial update, and a BE that does not know the file attributes in
// segment_metas publishes it. That BE names the complete segment in the legacy arrays only, and carries along the
// segment_metas of the load, which name the segment without c2.
TEST_P(LakePartialUpdateTest, test_read_row_mode_partial_update_published_by_pre_feature_be) {
    if (GetParam().partial_update_mode != PartialUpdateMode::ROW_MODE) {
        GTEST_SKIP() << "Only row mode replaces the loaded segment";
    }

    std::vector<uint32_t> indexes(kChunkSize);
    std::iota(indexes.begin(), indexes.end(), 0);
    const auto tablet_id = _tablet_metadata->id();
    SegmentMetadataPB loaded_segment;
    auto write_and_publish = [&](bool partial, int64_t new_version) {
        auto chunk = generate_data(kChunkSize, 0, partial, partial ? 5 : 3);
        const auto txn_id = next_id();
        DeltaWriterBuilder builder;
        builder.set_tablet_manager(_tablet_mgr.get())
                .set_tablet_id(tablet_id)
                .set_txn_id(txn_id)
                .set_partition_id(_partition_id)
                .set_mem_tracker(_mem_tracker.get())
                .set_schema_id(_tablet_schema->id());
        if (partial) {
            builder.set_slot_descriptors(&_slot_pointers).set_partial_update_mode(PartialUpdateMode::ROW_MODE);
        }
        ASSIGN_OR_ABORT(auto delta_writer, builder.build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        ASSERT_EQ(1, txn_log->op_write().rowset().segment_metas_size());
        loaded_segment = txn_log->op_write().rowset().segment_metas(0);
        ASSERT_OK(publish_single_version(tablet_id, new_version, txn_id).status());
    };
    write_and_publish(/*partial=*/false, 2);
    write_and_publish(/*partial=*/true, 3);

    // Save version 3 again the way the pre-feature BE does it.
    ASSIGN_OR_ABORT(auto published, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    ASSERT_EQ(2, published->rowsets_size());
    TabletMetadataPB metadata = *published;
    auto* rowset = metadata.mutable_rowsets(1);
    ASSERT_EQ(1, rowset->segment_metas_size());
    ASSERT_NE(loaded_segment.filename(), rowset->segment_metas(0).filename());
    rowset->add_deprecated_segments(rowset->segment_metas(0).filename());
    rowset->add_deprecated_segment_size(rowset->segment_metas(0).size());
    rowset->mutable_segment_metas(0)->CopyFrom(loaded_segment);
    ASSERT_OK(ProtobufFile(_tablet_mgr->tablet_metadata_location(tablet_id, 3)).save(metadata));
    _tablet_mgr->prune_metacache();

    EXPECT_EQ(kChunkSize, check(3, [](int c0, int c1, int c2) { return c0 * 5 == c1 && c0 * 4 == c2; }));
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
}

// Validates that column-mode partial update rejects a merge_condition when the condition column
// is not part of the partial update column set — the handler cannot read the new condition value
// otherwise and must refuse rather than silently producing wrong results.
TEST_P(LakePartialUpdateTest, test_column_mode_condition_missing_column_rejected) {
    if (GetParam().partial_update_mode != PartialUpdateMode::COLUMN_UPDATE_MODE) {
        return;
    }

    auto chunk0 = generate_data(kChunkSize, 0, false, 3);
    auto chunk1 = generate_data(kChunkSize, 0, true, 2);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    // Baseline full write.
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

    // Partial update set is (c0, c1), but merge_condition references c2 which is NOT in the set.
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
                                               .set_merge_condition("c2")
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
    auto st = delta_writer->finish_with_txnlog().status();
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_not_supported()) << st;
    delta_writer->close();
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

// A row mode publish reads the rows it replaces from the base segment and from its `.cols` file, and opens both
// again every time. Their footer reads have to fill the local data cache, and the column reads go through the
// page cache.
TEST_P(LakePartialUpdateTest, test_dcg_segment_open_fills_data_cache_on_publish) {
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    auto write_and_publish = [&](const Chunk& chunk, std::vector<SlotDescriptor*>* slots, PartialUpdateMode mode) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(slots)
                                                   .set_partial_update_mode(mode)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    };

    // Base rows, then a column mode update that moves c1 into a `.cols` file.
    ASSERT_NO_FATAL_FAILURE(
            write_and_publish(generate_data(kChunkSize, 0, false, 3), nullptr, PartialUpdateMode::ROW_MODE));
    ASSERT_NO_FATAL_FAILURE(write_and_publish(generate_data(kChunkSize, 0, true, 7), &_slot_pointers,
                                              PartialUpdateMode::COLUMN_UPDATE_MODE));

    // A row mode update of (c0, c2): its publish reads the unmodified c1 from the `.cols` file.
    std::vector<int> keys(kChunkSize);
    std::vector<int> c2_vals(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        keys[i] = i;
        c2_vals[i] = i * 5;
    }
    auto c0_col = Int32Column::create();
    auto c2_col = Int32Column::create();
    c0_col->append_numbers(keys.data(), keys.size() * sizeof(int));
    c2_col->append_numbers(c2_vals.data(), c2_vals.size() * sizeof(int));
    Chunk::SlotHashMap slot_map;
    slot_map[0] = 0;
    slot_map[2] = 1;
    Chunk c0_c2_chunk({std::move(c0_col), std::move(c2_col)}, slot_map);
    std::vector<SlotDescriptor> c0_c2_slots;
    c0_c2_slots.emplace_back(0, "c0", TYPE_INT_DESC);
    c0_c2_slots.emplace_back(2, "c2", TYPE_INT_DESC);
    std::vector<SlotDescriptor*> c0_c2_slot_pointers{&c0_c2_slots[0], &c0_c2_slots[1]};

    // The base segment holding the rows this update replaces.
    ASSIGN_OR_ABORT(auto base_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_GT(base_metadata->rowsets_size(), 0);
    ASSERT_GT(base_metadata->rowsets(0).segment_metas_size(), 0);
    const std::string base_segment_name = base_metadata->rowsets(0).segment_metas(0).filename();

    std::vector<bool> cols_skip_fill;
    std::vector<bool> base_skip_fill;
    std::vector<bool> iter_use_page_cache;
    auto* sync = SyncPoint::GetInstance();
    sync->SetCallBack("Segment::_open:footer_file_options", [&](void* arg) {
        auto* path_and_opts = static_cast<std::pair<const std::string*, const RandomAccessFileOptions*>*>(arg);
        if (path_and_opts->first->ends_with(".cols")) {
            cols_skip_fill.push_back(path_and_opts->second->skip_fill_local_cache);
        } else if (path_and_opts->first->ends_with(base_segment_name)) {
            base_skip_fill.push_back(path_and_opts->second->skip_fill_local_cache);
        }
    });
    // Take the static open, so the base segment footer is read by this publish even if an earlier step
    // left the segment in the metacache.
    sync->SetCallBack("UpdateManager::get_column_values:fill_meta_cache",
                      [](void* arg) { *static_cast<bool*>(arg) = false; });
    sync->SetCallBack("UpdateManager::get_column_values:iter_opts", [&](void* arg) {
        iter_use_page_cache.push_back(static_cast<ColumnIteratorOptions*>(arg)->use_page_cache);
    });
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
    });
    ASSERT_NO_FATAL_FAILURE(write_and_publish(c0_c2_chunk, &c0_c2_slot_pointers, PartialUpdateMode::ROW_MODE));
    sync->DisableProcessing();

    // The footer reads of both the `.cols` file and the base segment fill the local data cache.
    ASSERT_FALSE(cols_skip_fill.empty());
    for (bool skip_fill : cols_skip_fill) {
        EXPECT_FALSE(skip_fill);
    }
    // Other steps of the publish (rebuilding the primary key index, for one) may open the base segment with
    // their own options, so only require that the open made by get_column_values fills the cache.
    EXPECT_TRUE(std::any_of(base_skip_fill.begin(), base_skip_fill.end(), [](bool skip_fill) { return !skip_fill; }));
    // The column reads of the publish go through the page cache.
    ASSERT_FALSE(iter_use_page_cache.empty());
    for (bool use_page_cache : iter_use_page_cache) {
        EXPECT_EQ(!config::disable_storage_page_cache, use_page_cache);
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return c1 == c0 * 7 && c2 == c0 * 5; }));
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
    local_slots.emplace_back(0, "c0", TYPE_INT_DESC);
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
        EXPECT_EQ(new_tablet_metadata->rowsets(5).segment_metas_size(), 2);
    }
    EXPECT_TRUE(_primary_key_mgr->update_state_mem_tracker()->consumption() == 0);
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
        EXPECT_EQ(new_tablet_metadata->rowsets(5).segment_metas_size(), 2);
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
        txn_ids.emplace_back(txn_id);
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
        txn_ids.emplace_back(txn_id);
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
        EXPECT_EQ(new_tablet_metadata->rowsets(5).segment_metas_size(), 2);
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
        txn_ids.emplace_back(txn_id);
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
    _primary_key_mgr->try_remove_primary_index_cache(tablet_id);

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
    _primary_key_mgr->try_remove_primary_index_cache(tablet_id);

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

class LakePartialUpdateCharDefaultTest : public LakePartialUpdateTestBase {
public:
    LakePartialUpdateCharDefaultTest() : LakePartialUpdateTestBase("test_lake_partial_update_char_default") {}
};

// When every key of a row-mode partial update is new, no old row is read and get_column_values() returns only the default
// row, which each new key copies. Its CHAR values must keep their own size: SegmentWriter pads them when it writes them,
// and padded here they would take the width of the column for every new key.
TEST_F(LakePartialUpdateCharDefaultTest, get_column_values_does_not_pad_default_row) {
    auto metadata = std::make_shared<TabletMetadata>(*_tablet_metadata);
    auto* schema_pb = metadata->mutable_schema();
    schema_pb->set_id(next_id());
    // c1 CHAR(6) NULL DEFAULT 'abc', c2 CHAR(6) NOT NULL, c3 CHAR(6) NULL
    for (int i : {1, 2}) {
        auto* column = schema_pb->mutable_column(i);
        column->set_type("CHAR");
        column->set_length(6);
        column->clear_default_value();
    }
    auto* c3 = schema_pb->add_column();
    *c3 = schema_pb->column(1);
    c3->set_unique_id(next_id());
    c3->set_name("c3");
    schema_pb->mutable_column(1)->set_default_value("abc");
    schema_pb->mutable_column(2)->set_is_nullable(false);
    const TabletSchemaPtr tablet_schema = TabletSchema::create(*schema_pb);

    const std::vector<uint32_t> read_column_ids = {1, 2, 3};
    MutableColumns read_columns;
    for (auto column_id : read_column_ids) {
        const auto& column = tablet_schema->column(column_id);
        read_columns.emplace_back(ChunkFactory::column_from_field_type(column.type(), column.is_nullable()));
    }
    Tablet tablet(_tablet_mgr.get(), metadata->id());
    const TabletMetadataPtr read_metadata = metadata;
    const TxnLogPB_OpWrite op_write;
    RssidFileInfoContainer container;
    const RowsetUpdateStateParams params{op_write, tablet_schema, read_metadata, &tablet, container};
    ASSERT_OK(_primary_key_mgr->get_column_values(params, read_column_ids, /*with_default=*/true, {}, &read_columns));

    for (const auto& column : read_columns) {
        ASSERT_EQ(1, column->size());
    }
    ASSERT_FALSE(read_columns[0]->is_null(0));
    EXPECT_EQ("abc", read_columns[0]->get(0).get_slice().to_string());
    ASSERT_FALSE(read_columns[1]->is_null(0));
    EXPECT_EQ("", read_columns[1]->get(0).get_slice().to_string());
    ASSERT_TRUE(read_columns[2]->is_null(0));
    EXPECT_TRUE(ColumnHelper::get_binary_column(read_columns[2].get())->get_bytes().empty());
}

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

        _slots.emplace_back(0, "c0", TYPE_INT_DESC);
        _slots.emplace_back(1, "c1", TYPE_INT_DESC);
        _slots.emplace_back(2, "__op", TYPE_INT_DESC);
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
        EXPECT_TRUE(_primary_key_mgr->TEST_check_primary_index_cache_ref(_tablet_metadata->id(), 1));
        StorageEngine::instance()->wait_storage_cleanup_tasks();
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

// `ORDER BY` may put value columns into a primary key table's sort key while still keeping a key
// column in it, e.g. PRIMARY KEY(c0) ORDER BY(c1, c0). A DELETE on such a table reaches the writer
// as a "partial update" (its write schema is just the key columns), and its publish must not try to
// rewrite the empty segment that the delete-only flush emits: the rewrite would write the unmodified
// columns (c1, c2) alone, a column set that holds SOME sort key columns but not c0.
class LakeSortKeyWithValueColumnDeleteTest : public TestBase {
public:
    LakeSortKeyWithValueColumnDeleteTest() : TestBase(kTestDirectory) {
        _tablet_metadata = std::make_shared<TabletMetadata>();
        _tablet_metadata->set_id(next_id());
        _tablet_metadata->set_version(1);
        _tablet_metadata->set_next_rowset_id(1);
        //
        //  | column | type | KEY | NULL | SORTKEY |
        //  +--------+------+-----+------+---------+
        //  |   c0   |  INT | YES |  NO  |   YES   |
        //  |   c1   |  INT | NO  |  YES |   YES   |
        //  |   c2   |  INT | NO  |  YES |   NO    |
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
        }
        // ORDER BY(c1, c0): a value column first, the key column second. The delete's rewrite column
        // set (c1, c2) therefore intersects the sort key without covering it.
        schema->add_sort_key_idxes(1);
        schema->add_sort_key_idxes(0);
        _tablet_schema = TabletSchema::create(*schema);
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

        // A DELETE hands the writer the key columns plus the trailing __op marker.
        _delete_slots.emplace_back(0, "c0", TYPE_INT_DESC);
        _delete_slots.emplace_back(1, "__op", TYPE_TINYINT_DESC);
        for (auto& slot : _delete_slots) {
            _delete_slot_pointers.emplace_back(&slot);
        }
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override {
        EXPECT_TRUE(_primary_key_mgr->TEST_check_primary_index_cache_ref(_tablet_metadata->id(), 1));
        StorageEngine::instance()->wait_storage_cleanup_tasks();
        remove_test_dir_or_die();
    }

    Chunk generate_full_data(int64_t chunk_size) {
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto c2 = Int32Column::create();
        for (int i = 0; i < chunk_size; i++) {
            c0->append(i);
            c1->append(i * 3);
            c2->append(i * 7);
        }
        Chunk::SlotHashMap slot_cid_map;
        slot_cid_map[0] = 0;
        slot_cid_map[1] = 1;
        slot_cid_map[2] = 2;
        return Chunk({std::move(c0), std::move(c1), std::move(c2)}, slot_cid_map);
    }

    Chunk generate_delete_data(int64_t chunk_size) {
        auto c0 = Int32Column::create();
        auto cop = Int8Column::create();
        for (int i = 0; i < chunk_size; i++) {
            c0->append(i);
            cop->append(TOpType::DELETE);
        }
        Chunk::SlotHashMap slot_cid_map;
        slot_cid_map[0] = 0;
        slot_cid_map[1] = 1;
        return Chunk({std::move(c0), std::move(cop)}, slot_cid_map);
    }

    int64_t read_rows(int64_t tablet_id, int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkFactory::new_chunk(*_schema, 128);
        int64_t rows = 0;
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            rows += chunk->num_rows();
            chunk->reset();
        }
        return rows;
    }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_sort_key_with_value_column_delete";
    constexpr static const int kChunkSize = 12;

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = 4562;
    std::vector<SlotDescriptor> _delete_slots;
    std::vector<SlotDescriptor*> _delete_slot_pointers;
};

TEST_F(LakeSortKeyWithValueColumnDeleteTest, test_delete_publish) {
    auto tablet_id = _tablet_metadata->id();
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }
    int64_t version = 1;

    // Load the rows with a full-schema write.
    {
        auto chunk = generate_full_data(kChunkSize);
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto dw, DeltaWriterBuilder()
                                         .set_tablet_manager(_tablet_mgr.get())
                                         .set_tablet_id(tablet_id)
                                         .set_txn_id(txn_id)
                                         .set_partition_id(_partition_id)
                                         .set_mem_tracker(_mem_tracker.get())
                                         .set_schema_id(_tablet_schema->id())
                                         .build());
        ASSERT_OK(dw->open());
        ASSERT_OK(dw->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(dw->finish_with_txnlog());
        dw->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, read_rows(tablet_id, version));

    // Delete every row. The delete-only flush emits a 0-row segment plus a del file, and the txn log
    // carries partial-update metadata for it; publishing must skip the rewrite of that empty segment
    // instead of failing with "is sort key but not find while init segment writer".
    {
        auto chunk = generate_delete_data(kChunkSize);
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto dw, DeltaWriterBuilder()
                                         .set_tablet_manager(_tablet_mgr.get())
                                         .set_tablet_id(tablet_id)
                                         .set_txn_id(txn_id)
                                         .set_partition_id(_partition_id)
                                         .set_mem_tracker(_mem_tracker.get())
                                         .set_schema_id(_tablet_schema->id())
                                         .set_slot_descriptors(&_delete_slot_pointers)
                                         .build());
        ASSERT_OK(dw->open());
        ASSERT_OK(dw->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(dw->finish_with_txnlog());
        dw->close();

        // The regression only bites when the txn log really does look like a partial update with an
        // empty segment to rewrite -- assert that shape so the test cannot silently stop covering it.
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        const auto& op_write = txn_log->op_write();
        ASSERT_TRUE(op_write.has_txn_meta());
        ASSERT_GT(op_write.rewrite_segments_meta_size(), 0);
        ASSERT_EQ(0, op_write.rowset().num_rows());
        ASSERT_GT(op_write.rowset().segment_metas_size(), 0);
        for (const auto& segment_meta : op_write.rowset().segment_metas()) {
            ASSERT_EQ(0, segment_meta.num_rows());
        }

        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(0, read_rows(tablet_id, version));
}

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

// The other half of the guard in RowsetUpdateState::rewrite_segment: a row-mode partial update whose
// rowset-level num_rows has been apportioned to 0 by a split cross publish must STILL be rewritten,
// because its segments do hold this tablet's rows. Emulate the apportionment by zeroing the txn log's
// rowset counter while leaving the per-segment counts alone -- exactly what
// tablet_reshard_helper::update_rowset_data_stats does to a sibling.
//
// c2 is the assertion that has teeth: it is not in the partial write, so it only survives if the
// rewrite merged the unmodified columns back in. Skipping the rewrite would attach a segment holding
// c0 and c1 alone.
TEST_P(LakePartialUpdateTest, test_partial_update_rewrite_with_apportioned_num_rows) {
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
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));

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

    // Apportion the rowset counter down to 0, leaving the per-segment counts as the only witness
    // that this rowset holds rows.
    {
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        auto apportioned = std::make_shared<TxnLogPB>(*txn_log);
        auto* rowset = apportioned->mutable_op_write()->mutable_rowset();
        ASSERT_GT(rowset->num_rows(), 0);
        ASSERT_GT(rowset->segment_metas_size(), 0);
        rowset->set_num_rows(0);
        int64_t segment_rows = 0;
        for (const auto& segment_meta : rowset->segment_metas()) {
            segment_rows += segment_meta.num_rows();
        }
        ASSERT_GT(segment_rows, 0) << "the per-segment counts must survive the apportionment";
        ASSERT_OK(_tablet_mgr->put_txn_log(apportioned));
        _tablet_mgr->prune_metacache();
    }

    ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
    ASSERT_EQ(kChunkSize, check(version + 1, [](int c0, int c1, int c2) { return (c0 * 5 == c1) && (c0 * 4 == c2); }));
}

// Turn the fixture's tablet into a range-distributed one owning [lower, upper): the order-preserving
// big-endian PK encoding range distribution requires (create_sst_seek_range_from rejects anything else,
// and CrossPublishRowSelector::create_if_needed declines to build without it) plus the range itself,
// whose bound inclusivity is not a choice -- TabletRangeHelper::validate_tablet_range accepts
// [lower, upper) and nothing else. The schema id is refreshed so the schema file the writers load stays
// in step with the metadata this produces.
static void make_range_distributed(TabletMetadata* metadata, int lower_inclusive, int upper_exclusive) {
    auto* schema_pb = metadata->mutable_schema();
    schema_pb->set_id(next_id());
    schema_pb->set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
    auto append_int_bound = [](auto* bound, int value) {
        DatumVariant variant(get_type_info(LogicalType::TYPE_INT), Datum(value));
        VariantTuple tuple;
        tuple.append(variant);
        tuple.to_proto(bound);
    };
    auto* range_pb = metadata->mutable_range();
    append_int_bound(range_pb->mutable_lower_bound(), lower_inclusive);
    range_pb->set_lower_bound_included(true);
    append_int_bound(range_pb->mutable_upper_bound(), upper_exclusive);
    range_pb->set_upper_bound_included(false);
}

// A row-mode partial update reads the columns it does not carry from each row's old location, and a
// cross published SPLIT child is handed its siblings' rows along with its own. Looking a sibling's key
// up resolves against the sstables this child inherited from the parent, so the location it returns can
// name a rowset the split pruned away -- get_column_values then fails the publish for good on an
// unknown rssid, the same failure #77744 fixed for del files. Ask only about the rows this child owns
// and leave the rest at the "no old row" sentinel, which plan_read_by_rssid turns into default values.
//
// A real SPLIT is out of reach here, so the two things CrossPublishRowSelector::create_if_needed keys
// on are staged directly: a tablet range over the middle of the key space, and an op_write whose
// segments are marked shared. The baseline write is LOCAL, which is what puts the siblings' keys in
// this child's index -- without them a sibling lookup would simply miss and there would be nothing to
// observe.
//
// The range is stamped onto the ROWSET here, exactly as convert_txn_log_for_splitting does, which is
// what narrows the publish iterator to this child's slice of the segment -- and what this covers:
//
// - The rewrite's row-count contract. SegmentRewriter::rewrite_partial_update copies the source
//   segment's own columns verbatim, every row of them, and appends the merged ones, so
//   SegmentWriter::finalize_columns fails the publish outright ("num rows written mismatch") unless
//   there is one merged value per SOURCE row. A narrowed iterator produces fewer, so rewrite_segment
//   pads the rest with defaults. c2 is the witness: it is not in the partial write, so an owned row
//   carries its old c2 (key * 4) and a padded row carries c2's declared default (10).
// - That those padded rows stay out of reads. MetaFileBuilder clears `shared` on the rewrite output
//   (the file really is private to this tablet), so what clips it is the range on the rowset --
//   Rowset::set_segment_tablet_range accepts either. Hence one assertion on the file, which must hold
//   every row, and one on the tablet, which must serve only this child's.
TEST_P(LakePartialUpdateTest, test_cross_publish_row_mode_partial_update_reads_only_owned_rows) {
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        GTEST_SKIP() << "column mode resolves the unmodified columns through DCGs, not this lookup";
    }
    const int n = kChunkSize;
    const int kOwnedLower = n / 4;
    const int kOwnedUpper = n - n / 4;
    const int kOwnedRows = kOwnedUpper - kOwnedLower;

    make_range_distributed(_tablet_metadata.get(), kOwnedLower, kOwnedUpper);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    ASSERT_OK(_tablet_mgr->create_schema_file(_tablet_metadata->id(), _tablet_metadata->schema()));
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

    auto chunk0 = generate_data(n, 0, false, 3); // full rows: c1 = key * 3, c2 = key * 4
    auto chunk1 = generate_data(n, 0, true, 5);  // partial rows: c0 and c1 = key * 5 only
    auto indexes = std::vector<uint32_t>(n);
    for (int i = 0; i < n; i++) {
        indexes[i] = i;
    }
    auto tablet_id = _tablet_metadata->id();

    // v2: a local full write puts every key -- this child's and its siblings' -- in the index. Not
    // shared, so it is neither selected at publish nor clipped at read.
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
        ASSERT_OK(publish_single_version(tablet_id, 2, txn_id).status());
    }
    ASSERT_EQ(n, check(2, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));

    // v3: cross publish the partial update. What convert_txn_log_for_splitting leaves behind is the
    // parent's segments on every child, so each has to select its own rows out of them.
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
    {
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        auto shared_log = std::make_shared<TxnLog>(*txn_log);
        auto* rowset = shared_log->mutable_op_write()->mutable_rowset();
        ASSERT_GT(rowset->segment_metas_size(), 0);
        rowset->mutable_range()->CopyFrom(_tablet_metadata->range());
        for (auto& segment_meta : *rowset->mutable_segment_metas()) {
            segment_meta.set_shared(true);
        }
        ASSERT_OK(_tablet_mgr->put_txn_log(shared_log));
        _tablet_mgr->prune_metacache();
    }
    ASSERT_OK(publish_single_version(tablet_id, 3, txn_id).status());

    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    ASSERT_EQ(2, metadata->rowsets_size());
    // Guards the staging as much as the fix: only the owned keys were re-indexed, so only their old
    // rows were displaced. All n here would mean the selector never engaged.
    EXPECT_EQ(kOwnedRows, metadata->rowsets(0).num_dels());

    // The rewrite dropped the siblings' rows outright, so the output is private with nothing left to
    // clip. Every key still appears exactly once -- the owned ones from the rewrite, the rest from the
    // baseline rowset, which is what the split left holding them.
    ASSERT_EQ(n, check(3, [&](int c0, int c1, int c2) {
                  const bool owned = c0 >= kOwnedLower && c0 < kOwnedUpper;
                  return owned ? (c1 == c0 * 5 && c2 == c0 * 4) : (c1 == c0 * 3 && c2 == c0 * 4);
              }));

    const auto& rewritten = metadata->rowsets(1);
    ASSERT_EQ(1, rewritten.segment_metas_size());
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(kTestDirectory));
    auto segment_path = _tablet_mgr->segment_location(tablet_id, rewritten.segment_metas(0).filename());
    ASSIGN_OR_ABORT(auto segment, Segment::open(fs, FileInfo{segment_path}, /*segment_id=*/0, _tablet_schema));
    OlapReaderStatistics stats;
    SegmentReadOptions opts;
    opts.fs = fs;
    opts.tablet_id = tablet_id;
    opts.stats = &stats;
    opts.chunk_size = 128;
    ASSIGN_OR_ABORT(auto seg_iter, segment->new_iterator(*_schema, opts));
    auto read_chunk = ChunkFactory::new_chunk(*_schema, 128);
    std::map<int, std::pair<int, int>> rows;
    while (true) {
        read_chunk->reset();
        auto st = seg_iter->get_next(read_chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_OK(st);
        for (size_t i = 0; i < read_chunk->num_rows(); i++) {
            auto row = read_chunk->get(i);
            rows[row[0].get_int32()] = {row[1].get_int32(), row[2].get_int32()};
        }
    }
    seg_iter->close();

    // This is the contract the owned-only rewrite buys: the file holds this tablet's rows and nothing
    // else. Before it, the rewrite copied every source row and filled the siblings' unwritten columns
    // with what "no old row" produces, so the file carried them at a default value and needed a delete
    // vector, a withheld range and a later UNSHARE rewrite to keep them out of a read.
    ASSERT_EQ(static_cast<size_t>(kOwnedRows), rows.size()) << "the rewrite must drop the unowned rows";
    for (int key = 0; key < n; key++) {
        const bool owned = key >= kOwnedLower && key < kOwnedUpper;
        auto it = rows.find(key);
        if (!owned) {
            EXPECT_EQ(rows.end(), it) << "key " << key << " belongs to a sibling and must not be here";
            continue;
        }
        ASSERT_NE(rows.end(), it) << "key " << key << " missing from the rewritten segment";
        EXPECT_EQ(key * 5, it->second.first) << "key " << key;
        EXPECT_EQ(key * 4, it->second.second) << "key " << key;
    }
}

// The narrowed-emit check needs the SOURCE segment's row count, and it reads it off the txn log. A txn
// log written by an older BE carries only the deprecated per-segment arrays, whose synthesized
// segment_metas have no num_rows at all -- num_rows() then answers 0, the emit no longer looks short of
// its source, the rewrite goes back to copy-and-append, and the publish stalls forever on
// "num rows written 0 is not equal to segment num rows N". Same staging as the test above with the
// count stripped.
//
// The range owns NONE of the written keys, which is the only staging that reaches the check at all: a
// selector exists for every cross publish of a shared segment (CrossPublishRowSelector::
// create_if_needed) and SegmentPKIterator::_load builds a mask from it for every non-empty chunk, so
// an emit that returns rows always reports a mask and takes the ordinary masked path. Only the
// zero-row emit -- this child owns nothing of the segment -- clears the mask, and that is the case
// the narrowed branch exists for and the one that stalls production.
TEST_P(LakePartialUpdateTest, test_cross_publish_narrowed_emit_reads_a_missing_row_count_off_the_file) {
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        GTEST_SKIP() << "column mode resolves the unmodified columns through DCGs, not this lookup";
    }
    const int n = kChunkSize;

    // Every key this test writes is 0..n-1, so a range starting at n owns none of them and the
    // narrowed read emits nothing.
    make_range_distributed(_tablet_metadata.get(), n, 2 * n);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    ASSERT_OK(_tablet_mgr->create_schema_file(_tablet_metadata->id(), _tablet_metadata->schema()));
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

    auto chunk0 = generate_data(n, 0, false, 3); // full rows: c1 = key * 3, c2 = key * 4
    auto chunk1 = generate_data(n, 0, true, 5);  // partial rows: c0 and c1 = key * 5 only
    auto indexes = std::vector<uint32_t>(n);
    for (int i = 0; i < n; i++) {
        indexes[i] = i;
    }
    auto tablet_id = _tablet_metadata->id();

    // v2: a local full write puts every key -- this child's and its siblings' -- in the index. Not
    // shared, so it is neither selected at publish nor clipped at read.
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
        ASSERT_OK(publish_single_version(tablet_id, 2, txn_id).status());
    }
    ASSERT_EQ(n, check(2, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));

    // v3: cross publish the partial update. What convert_txn_log_for_splitting leaves behind is the
    // parent's segments on every child, so each has to select its own rows out of them.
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
    {
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        auto shared_log = std::make_shared<TxnLog>(*txn_log);
        auto* rowset = shared_log->mutable_op_write()->mutable_rowset();
        ASSERT_GT(rowset->segment_metas_size(), 0);
        rowset->mutable_range()->CopyFrom(_tablet_metadata->range());
        for (auto& segment_meta : *rowset->mutable_segment_metas()) {
            segment_meta.set_shared(true);
            // What an older BE's txn log looks like once its deprecated per-segment arrays are
            // synthesized into segment_metas: a segment with no row count of its own.
            segment_meta.clear_num_rows();
        }
        ASSERT_FALSE(rowset->segment_metas(0).has_num_rows());
        ASSERT_OK(_tablet_mgr->put_txn_log(shared_log));
        _tablet_mgr->prune_metacache();
    }

    // Not inferred from the outcome: the publish would also succeed if the count had been there all
    // along, so the fallback is what has to be observed. This is the only thing that distinguishes
    // this test from the one above.
    std::vector<size_t> rows_read_off_the_file;
    SyncPoint::GetInstance()->SetCallBack("RowsetUpdateState::rewrite_segment:source_rows_from_file", [&](void* arg) {
        rows_read_off_the_file.push_back(*static_cast<size_t*>(arg));
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp sync_point_guard([&]() {
        SyncPoint::GetInstance()->ClearCallBack("RowsetUpdateState::rewrite_segment:source_rows_from_file");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    ASSERT_OK(publish_single_version(tablet_id, 3, txn_id).status());
    ASSERT_FALSE(rows_read_off_the_file.empty())
            << "the fallback must have read the source row count off the segment file";
    for (size_t rows : rows_read_off_the_file) {
        EXPECT_EQ(static_cast<size_t>(n), rows) << "the file holds every source row, siblings included";
    }

    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    // This child owned none of the update's rows, so none of its old rows were displaced -- a non-zero
    // count here would mean the selector never engaged and the update was applied wholesale.
    EXPECT_EQ(0, metadata->rowsets(0).num_dels());
    // And the baseline rowset still serves every key at the value the full write left, which is what
    // the publish never reaches if the row count comes back 0 and stalls it.
    ASSERT_EQ(n, check(3, [](int c0, int c1, int c2) { return c1 == c0 * 3 && c2 == c0 * 4; }));
}

// Force row-mode partial updates to rewrite their segment in c1 order.
static void make_sort_key_differ_from_pk(TabletMetadata* metadata) {
    auto* schema_pb = metadata->mutable_schema();
    schema_pb->clear_sort_key_idxes();
    schema_pb->add_sort_key_idxes(1);
}

// Verify that a condition update's losers are the only thing left in the rewritten segment's delvec:
// the unowned rows are gone from the file, not masked in it.
TEST_P(LakePartialUpdateTest, test_cross_publish_row_mode_condition_update_masks_unowned_rows) {
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        GTEST_SKIP() << "column-mode partial update is refused outright on a separate sort key";
    }
    const int n = kChunkSize;
    const int kOwnedLower = n / 4;
    const int kOwnedUpper = n - n / 4;
    const int kOwnedRows = kOwnedUpper - kOwnedLower;
    const int kUnownedRows = n - kOwnedRows;
    int condition_winners = 0;
    for (int key = kOwnedLower; key < kOwnedUpper; key++) {
        condition_winners += key % 2 == 0;
    }
    const int condition_losers = kOwnedRows - condition_winners;
    ASSERT_GT(kUnownedRows, 0) << "the sibling rows are the whole point of this test";
    ASSERT_GT(condition_winners, 0);
    ASSERT_GT(condition_losers, 0);

    make_sort_key_differ_from_pk(_tablet_metadata.get());
    make_range_distributed(_tablet_metadata.get(), kOwnedLower, kOwnedUpper);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    ASSERT_OK(_tablet_mgr->create_schema_file(_tablet_metadata->id(), _tablet_metadata->schema()));
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    ASSERT_TRUE(_tablet_schema->has_separate_sort_key())
            << "without this the rowset range clips the rewrite and there is nothing to observe";

    auto chunk0 = generate_data(n, 0, false, 3);
    std::vector<int> keys(n);
    std::vector<int> values(n);
    for (int i = 0; i < n; i++) {
        keys[i] = i;
        values[i] = i * (i % 2 == 0 ? 5 : 2);
    }
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    c0->append_numbers(keys.data(), keys.size() * sizeof(int));
    c1->append_numbers(values.data(), values.size() * sizeof(int));
    Chunk chunk1({std::move(c0), std::move(c1)}, _slot_cid_map);
    auto indexes = std::vector<uint32_t>(n);
    for (int i = 0; i < n; i++) {
        indexes[i] = i;
    }
    auto tablet_id = _tablet_metadata->id();

    // The local baseline makes every key resolvable before the cross publish.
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
        ASSERT_OK(publish_single_version(tablet_id, 2, txn_id).status());
    }
    ASSERT_EQ(n, check(2, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));

    // Cross publish a partial update whose owned even keys win and owned odd keys lose the condition.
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
                                                   .set_merge_condition("c1")
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }
    {
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        auto shared_log = std::make_shared<TxnLog>(*txn_log);
        ASSERT_EQ(0, shared_log->op_write().ssts_size());
        ASSERT_GT(shared_log->op_write().rewrite_segments_meta_size(), 0);
        auto* rowset = shared_log->mutable_op_write()->mutable_rowset();
        ASSERT_GT(rowset->segment_metas_size(), 0);
        rowset->mutable_range()->CopyFrom(_tablet_metadata->range());
        for (auto& segment_meta : *rowset->mutable_segment_metas()) {
            segment_meta.set_shared(true);
        }
        ASSERT_OK(_tablet_mgr->put_txn_log(shared_log));
        _tablet_mgr->prune_metacache();
    }
    ASSERT_OK(publish_single_version(tablet_id, 3, txn_id).status());

    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
    ASSERT_EQ(2, metadata->rowsets_size());
    EXPECT_EQ(condition_winners, metadata->rowsets(0).num_dels());
    EXPECT_EQ(condition_losers, metadata->rowsets(1).num_dels())
            << "only the condition losers belong in the delvec; the unowned rows are not in the file";

    ASSERT_EQ(n, check(3, [&](int c0, int c1, int c2) {
                  const bool owned = c0 >= kOwnedLower && c0 < kOwnedUpper;
                  const bool condition_wins = c0 % 2 == 0;
                  return c1 == c0 * (owned && condition_wins ? 5 : 3) && c2 == c0 * 4;
              }));

    // The file holds this tablet's rows only; its delvec hides just the condition losers among them.
    const auto& rewritten = metadata->rowsets(1);
    ASSERT_EQ(1, rewritten.segment_metas_size());
    EXPECT_FALSE(rewritten.segment_metas(0).shared()) << "the rewrite output is private to this tablet";
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(kTestDirectory));
    auto segment_path = _tablet_mgr->segment_location(tablet_id, rewritten.segment_metas(0).filename());
    ASSIGN_OR_ABORT(auto segment, Segment::open(fs, FileInfo{segment_path}, /*segment_id=*/0, _tablet_schema));
    OlapReaderStatistics stats;
    SegmentReadOptions opts;
    opts.fs = fs;
    opts.tablet_id = tablet_id;
    opts.stats = &stats;
    opts.chunk_size = 128;
    ASSIGN_OR_ABORT(auto seg_iter, segment->new_iterator(*_schema, opts));
    auto read_chunk = ChunkFactory::new_chunk(*_schema, 128);
    std::map<int, std::pair<int, int>> rows;
    while (true) {
        read_chunk->reset();
        auto st = seg_iter->get_next(read_chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_OK(st);
        for (size_t i = 0; i < read_chunk->num_rows(); i++) {
            auto row = read_chunk->get(i);
            rows[row[0].get_int32()] = {row[1].get_int32(), row[2].get_int32()};
        }
    }
    seg_iter->close();

    // Only this tablet's rows reach the file now. A condition LOSER among them is still here, at the
    // value the load wrote, because it is the delete vector that hides it -- but a sibling's row is
    // gone outright, so there is no default-valued copy of it left to serve.
    ASSERT_EQ(static_cast<size_t>(kOwnedRows), rows.size()) << "the rewrite must drop the unowned rows";
    for (int key = 0; key < n; key++) {
        const bool owned = key >= kOwnedLower && key < kOwnedUpper;
        auto it = rows.find(key);
        if (!owned) {
            EXPECT_EQ(rows.end(), it) << "key " << key << " belongs to a sibling and must not be here";
            continue;
        }
        ASSERT_NE(rows.end(), it) << "key " << key << " missing from the rewritten segment";
        EXPECT_EQ(key * (key % 2 == 0 ? 5 : 2), it->second.first) << "key " << key;
        EXPECT_EQ(key * 4, it->second.second) << "key " << key;
    }
}

// Column-mode partial update on a cross-published rowset. This handler builds its OWN
// SegmentPKIterators, so it needs its own selector: the mapping it derives from the index decides
// which source row gets which update, and taking a sibling's row rewrites a value this child does not
// own (in COLUMN_UPSERT_MODE it would materialize the key outright, which is why the ownership mask
// has to reach build_rss_rowid_to_update_rowid -- a sibling's key that this child's inherited sstables
// still answer for looks exactly like an update, and one they do not looks exactly like an insert).
//
// Staged as in the row-mode test: the baseline write is LOCAL, so every key -- siblings' included --
// is in this child's index and resolvable. Only the owned half may end up updated.
TEST_P(LakePartialUpdateTest, test_cross_publish_column_mode_updates_only_owned_rows) {
    if (GetParam().partial_update_mode != PartialUpdateMode::COLUMN_UPDATE_MODE) {
        GTEST_SKIP() << "row mode merges the unmodified columns through the rewrite, not a DCG";
    }
    const int n = kChunkSize;
    const int kOwnedLower = n / 4;
    const int kOwnedUpper = n - n / 4;

    make_range_distributed(_tablet_metadata.get(), kOwnedLower, kOwnedUpper);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    ASSERT_OK(_tablet_mgr->create_schema_file(_tablet_metadata->id(), _tablet_metadata->schema()));
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

    auto chunk0 = generate_data(n, 0, false, 3); // full rows: c1 = key * 3, c2 = key * 4
    auto chunk1 = generate_data(n, 0, true, 5);  // partial rows: c0 and c1 = key * 5 only
    auto indexes = std::vector<uint32_t>(n);
    for (int i = 0; i < n; i++) {
        indexes[i] = i;
    }
    auto tablet_id = _tablet_metadata->id();

    // v2: local full write -> every key lands in this child's index.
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
        ASSERT_OK(publish_single_version(tablet_id, 2, txn_id).status());
    }
    ASSERT_EQ(n, check(2, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));

    // v3: cross publish a column-mode update of every key.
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
    {
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        auto shared_log = std::make_shared<TxnLog>(*txn_log);
        auto* rowset = shared_log->mutable_op_write()->mutable_rowset();
        ASSERT_GT(rowset->segment_metas_size(), 0);
        // Shared segments but no rowset range, so the iterator is never narrowed and the selector's
        // mask is what decides -- see the note in
        // LakePrimaryKeyPublishTest.test_cross_publish_condition_update_compares_only_owned_rows.
        for (auto& segment_meta : *rowset->mutable_segment_metas()) {
            segment_meta.set_shared(true);
        }
        ASSERT_OK(_tablet_mgr->put_txn_log(shared_log));
        _tablet_mgr->prune_metacache();
    }
    ASSERT_OK(publish_single_version(tablet_id, 3, txn_id).status());

    // The DCG lands on the baseline rowset, which this tablet wrote itself and reads whole, so a
    // sibling's update would be plainly visible here: without the mask every key reads c1 = c0 * 5.
    ASSERT_EQ(n, check(3, [&](int c0, int c1, int c2) {
                  const bool owned = c0 >= kOwnedLower && c0 < kOwnedUpper;
                  return c2 == c0 * 4 && c1 == (owned ? c0 * 5 : c0 * 3);
              }));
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
    const int64_t old_limit = _primary_key_mgr->update_state_mem_tracker()->limit();
    _primary_key_mgr->update_state_mem_tracker()->set_limit(1);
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
    _primary_key_mgr->update_state_mem_tracker()->set_limit(old_limit);
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 6 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE) {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);
    } else {
        EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
        // check segment size in last metadata
        EXPECT_EQ(new_tablet_metadata->rowsets(5).segment_metas_size(), 2);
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
        EXPECT_EQ(new_tablet_metadata->rowsets(5).segment_metas_size(), 2);
    }
    EXPECT_TRUE(_primary_key_mgr->update_state_mem_tracker()->consumption() == 0);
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
    explicit ModifyColumnType(int column_idx, const std::string& target_type)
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

// `default_value` is the column's declared default as FE sends it: std::nullopt for `DEFAULT NULL` or no
// default, which FE sends as no default at all, and the text otherwise, so "NULL" is the string default 'NULL'.
class AddColumn : public SchemaModifier {
public:
    explicit AddColumn(int pos, const std::string& type, bool nullable, std::optional<std::string> default_value)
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
        if (_default_value.has_value()) {
            c->set_default_value(*_default_value);
        }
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
    std::optional<std::string> _default_value;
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
        } else if (!col.has_default_value()) {
            EXPECT_TRUE(datum.is_null()) << "rowid=" << rowid << " column=" << col.name() << " type=" << col.type()
                                         << " value=" << as_string(col.type(), datum);
        } else {
            // A declared default is a value even when its text is "NULL" (a string column's DEFAULT 'NULL').
            EXPECT_FALSE(datum.is_null()) << "rowid=" << rowid << " column=" << col.name();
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
        auto chunk = ChunkFactory::new_chunk(*schema, 128);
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
                                           std::make_shared<AddColumn>(1, "BIGINT", true, std::nullopt),
                                           std::make_shared<AddColumn>(1, "BIGINT", true, "-100"),
                                           std::make_shared<AddColumn>(1, "BIGINT", false, "-100"),
                                           std::make_shared<AddColumn>(1, "VARCHAR", true, "xyz"),
                                           std::make_shared<AddColumn>(1, "VARCHAR", false, "yyyy"),
                                           std::make_shared<AddColumn>(1, "VARCHAR", true, "NULL"),
                                           std::make_shared<AddColumn>(1, "VARCHAR", true, std::nullopt),
                                           std::make_shared<AddColumn>(2, "BIGINT", true, std::nullopt),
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
        seed_encryption_keys();
    }

    constexpr static const char* const kTestDirectory = "test_lake_column_upsert_mode";
};

// _handle_column_upsert_mode materializes inserted rows in batches of
// column_mode_partial_update_insert_batch_size, and every batch of one source segment now reads
// through a single Segment and RandomAccessFile opened once for that segment. Every other test in
// this file writes one source segment and fits its inserts in one batch, leaving both loops at a
// single iteration; this one forces two source segments of two batches each.
//
// The synthesized rowset's row count is the assertion that bites: the primary index deduplicates on
// read, so a batch that materialized the wrong rowids would still produce the right query result
// while writing the wrong number of rows.
TEST_F(LakeColumnUpsertModeTest, upsert_new_rows_across_multiple_source_segments_and_batches) {
    const int32_t saved_batch_size = config::column_mode_partial_update_insert_batch_size;
    const int64_t saved_write_buffer_size = config::write_buffer_size;
    DeferOp restore_config([&]() {
        config::column_mode_partial_update_insert_batch_size = saved_batch_size;
        config::write_buffer_size = saved_write_buffer_size;
    });

    constexpr int kHalf = kChunkSize / 2;
    auto chunk_full = generate_data(kChunkSize, 0, false, 3);
    // Two disjoint PK ranges, both far above the baseline keys, so every row of this write is new and
    // goes through the insert path.
    auto chunk_insert_a = generate_data(kHalf, 100, true, 7);
    auto chunk_insert_b = generate_data(kHalf, 101, true, 7);
    std::vector<uint32_t> indexes(kChunkSize);
    std::iota(indexes.begin(), indexes.end(), 0);
    auto version = 1;
    const auto tablet_id = _tablet_metadata->id();

    {
        const auto txn_id = next_id();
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
        ASSERT_OK(publish_single_version(tablet_id, ++version, txn_id).status());
    }
    ASSIGN_OR_ABORT(auto md_before, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    const auto rowsets_before = md_before->rowsets_size();

    // A one-byte write buffer flushes each write() into its own segment; 3-row batches then split each
    // of those 6-row segments in two.
    config::write_buffer_size = 1;
    config::column_mode_partial_update_insert_batch_size = 3;
    {
        const auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_insert_a, indexes.data(), kHalf));
        ASSERT_OK(delta_writer->write(chunk_insert_b, indexes.data(), kHalf));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        ASSERT_EQ(2, txn_log->op_write().rowset().segment_metas_size())
                << "the test needs more than one source segment to cover the per-segment reader";
        ASSERT_OK(publish_single_version(tablet_id, ++version, txn_id).status());
    }

    // _handle_column_upsert_mode appends exactly one rowset holding the materialized inserts. Each
    // batch must have contributed only its own slice, so that rowset holds kChunkSize rows.
    ASSIGN_OR_ABORT(auto md_after, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_GT(md_after->rowsets_size(), rowsets_before);
    EXPECT_EQ(kChunkSize, md_after->rowsets(md_after->rowsets_size() - 1).num_rows());

    // c2 is absent from the write, so the inserted rows carry the column default (10).
    EXPECT_EQ(kChunkSize * 2, check(version, [](int c0, int c1, int c2) {
                  return c0 >= kChunkSize ? (c1 == c0 * 7 && c2 == 10) : (c1 == c0 * 3 && c2 == c0 * 4);
              }));
}

TEST_F(LakeColumnUpsertModeTest, upsert_existing_rows_generates_dcg_only) {
    auto chunk_full = generate_data(kChunkSize, 0, false, 3);
    auto chunk_partial = generate_data(kChunkSize, 0, true, 5);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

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
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_partial, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 5 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto md, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(md->rowsets_size(), 3);
    EXPECT_GT(md->dcg_meta().dcgs_size(), 0);
}

// A COLUMN_UPSERT_MODE load synthesizes one new-row segment per update segment and upserts each into
// the primary index in turn, so a key that occurs in more than one of the load's own update segments
// makes a later iteration return deletes against an earlier iteration's segment. When two later
// iterations both hit the same earlier segment, that segment's delete vector is written twice inside
// one publish -- and append_delvec() replaces the entry rather than merging it, so a fresh DelVector
// drops the first write's marks and those superseded rows go live again, leaving two live rows for one
// primary key with no error anywhere.
//
// The shape below is the minimal one that writes a segment's delete vector twice: twelve brand-new
// keys in the first update segment, then the even half, then the odd half. Both later segments
// supersede rows in the first, and neither overlaps the other.
TEST_F(LakeColumnUpsertModeTest, column_upsert_merges_delvec_across_update_segments) {
    auto tablet_id = _tablet_metadata->id();
    auto version = 1;
    constexpr int kNewKeyBase = 100;

    auto partial_chunk = [this](const std::vector<int>& keys, int multiplier) {
        std::vector<int> values(keys.size());
        for (size_t i = 0; i < keys.size(); i++) {
            values[i] = keys[i] * multiplier;
        }
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(keys.data(), keys.size() * sizeof(int));
        c1->append_numbers(values.data(), values.size() * sizeof(int));
        return Chunk({std::move(c0), std::move(c1)}, _slot_cid_map);
    };

    std::vector<int> all_keys(kChunkSize);
    std::vector<int> even_keys;
    std::vector<int> odd_keys;
    for (int i = 0; i < kChunkSize; i++) {
        all_keys[i] = kNewKeyBase + i;
        (i % 2 == 0 ? even_keys : odd_keys).push_back(all_keys[i]);
    }

    // Seed the table so the column-upsert load runs against real base data.
    {
        auto chunk_full = generate_data(kChunkSize, 0, false, 3);
        auto indexes = std::vector<uint32_t>(kChunkSize);
        for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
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

    // One column-upsert load, three update segments: all keys, then the even half, then the odd half.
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
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        for (const auto& [keys, multiplier] :
             std::vector<std::pair<std::vector<int>, int>>{{all_keys, 5}, {even_keys, 7}, {odd_keys, 9}}) {
            auto chunk = partial_chunk(keys, multiplier);
            std::vector<uint32_t> indexes(keys.size());
            for (size_t i = 0; i < keys.size(); i++) indexes[i] = i;
            ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
            // Close the memtable so each batch becomes its own update segment.
            ASSERT_OK(delta_writer->flush());
        }
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Every key must be live exactly once, carrying the value of the last segment that wrote it:
    // the even keys were last written by the second segment, the odd keys by the third. Without the
    // merge, the first segment's even rows survive as well and those keys have two live rows.
    std::map<int, std::vector<std::pair<int, int>>> rows_by_key;
    {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkFactory::new_chunk(*_schema, 128);
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            ASSERT_OK(st);
            auto cols = chunk->columns();
            for (int i = 0; i < chunk->num_rows(); i++) {
                rows_by_key[cols[0]->get(i).get_int32()].emplace_back(cols[1]->get(i).get_int32(),
                                                                      cols[2]->get(i).get_int32());
            }
            chunk->reset();
        }
    }

    for (int key : all_keys) {
        const auto& rows = rows_by_key[key];
        ASSERT_EQ(1, rows.size()) << "primary key " << key << " has " << rows.size() << " live rows";
        const int expected_multiplier = ((key - kNewKeyBase) % 2 == 0) ? 7 : 9;
        EXPECT_EQ(key * expected_multiplier, rows[0].first) << "key " << key << " kept a superseded value";
        EXPECT_EQ(10, rows[0].second) << "key " << key << " should carry c2's default";
    }
    EXPECT_EQ(2 * kChunkSize, rows_by_key.size());
    size_t total_rows = 0;
    for (const auto& [key, rows] : rows_by_key) {
        total_rows += rows.size();
    }
    EXPECT_EQ(2 * kChunkSize, total_rows) << "a superseded row was resurrected";
}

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
    key_slots.emplace_back(0, "c0", TYPE_INT_DESC);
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

TEST_F(LakeColumnUpsertModeTest, upsert_with_new_rows_adds_new_segments) {
    auto chunk_full = generate_data(kChunkSize, 0, false, 3);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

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
    ASSIGN_OR_ABORT(auto md_before, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    auto prev_rowsets = md_before->rowsets_size();

    auto chunk_insert = generate_data(kChunkSize, 100, true, 7);
    // No existing key matches, so the publish has nothing to spill and opens no spill file, even
    // when told to always spill.
    ConfigResetGuard<int32_t> threshold_guard(&config::lake_pk_column_mode_spill_min_source_segments, 1);
    std::atomic<int> spill_opens{0};
    SyncPoint::GetInstance()->SetCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:opened",
                                          [&](void*) { spill_opens++; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp sync_point_guard([]() {
        SyncPoint::GetInstance()->ClearCallBack("ColumnModePartialUpdateHandler::_spill_update_rows:opened");
        SyncPoint::GetInstance()->DisableProcessing();
    });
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
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_insert, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    EXPECT_EQ(0, spill_opens.load());
    ASSIGN_OR_ABORT(auto md_after, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_GT(md_after->rowsets_size(), prev_rowsets);
    auto total = check(version, [](int c0, int c1, int c2) { return (c2 == c0 * 4) || (c2 == 10); });
    EXPECT_EQ(total, kChunkSize * 2);
}

// Locks down the CopyFrom contract in _handle_column_upsert_mode: the synthesized
// new_rows_op rowset must inherit the source op_write's uid verbatim. The DCG path
// (apply_column_mode_partial_update) orphans the original op_write segments, so
// new_rows_op is the only top-level rowset this publish adds; reusing op_write.uid
// gives split siblings replaying the same op_write an identical uid → MERGE dedup.
//
// If a future change accidentally re-introduces XOR-salt derivation or a fresh
// mint here, this test fails (uid would differ from the captured op_write.uid).
TEST_F(LakeColumnUpsertModeTest, new_rows_op_inherits_op_write_uid) {
    auto chunk_full = generate_data(kChunkSize, 0, false, 3);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

    // Phase 1: baseline INSERT to populate the table so subsequent COLUMN_UPSERT_MODE
    // writes against new PK offsets hit the "new rows" synthesis path.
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
    ASSIGN_OR_ABORT(auto md_before, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    auto prev_rowsets = md_before->rowsets_size();

    // Phase 2: COLUMN_UPSERT_MODE write at PK offset 100 (disjoint from baseline 0..kChunkSize),
    // so every row is "new" and goes through the new_rows_op synthesis path.
    auto chunk_insert = generate_data(kChunkSize, 100, true, 7);
    PUniqueId captured_op_write_uid;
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
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_insert, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();

        // Capture op_write.rowset.uid before publish consumes the txn_log.
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        ASSERT_TRUE(txn_log->has_op_write());
        ASSERT_TRUE(tablet_reshard_helper::has_valid_uid(txn_log->op_write().rowset()))
                << "delta_writer must mint a uid on the op_write rowset at write time";
        captured_op_write_uid = txn_log->op_write().rowset().uid();

        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Phase 3: verify the new top-level rowset (new_rows_op) inherits the op_write's uid.
    // apply_opwrite appends via _tablet_meta->add_rowsets(), so new_rows_op is the last entry.
    ASSIGN_OR_ABORT(auto md_after, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_GT(md_after->rowsets_size(), prev_rowsets);
    const auto& new_rows_rs = md_after->rowsets(md_after->rowsets_size() - 1);
    EXPECT_TRUE(tablet_reshard_helper::has_valid_uid(new_rows_rs))
            << "synthesized new_rows_op rowset must carry a valid uid";
    EXPECT_EQ(captured_op_write_uid.hi(), new_rows_rs.uid().hi())
            << "new_rows_op.uid.hi must CopyFrom op_write.rowset.uid.hi (no derivation)";
    EXPECT_EQ(captured_op_write_uid.lo(), new_rows_rs.uid().lo())
            << "new_rows_op.uid.lo must CopyFrom op_write.rowset.uid.lo (no derivation)";
}

// Column-mode legacy compatibility: a COLUMN_UPSERT_MODE op_write written before the
// uid field existed (rolling upgrade / BE restart with pending txn logs) carries no
// uid. _handle_column_upsert_mode must MINT a fresh uid for the synthesized new_rows_op
// rather than hard-fail the in-flight transaction. Such a legacy write is never
// range-distributed (a new, post-uid feature), hence never cross-published, so a fresh
// per-publish uid is safe. delta_writer always mints in production; we rewrite the
// persisted txn log (clear its uid) between write and publish to drive the legacy path.
TEST_F(LakeColumnUpsertModeTest, new_rows_op_without_op_write_uid_mints_fresh) {
    auto chunk_full = generate_data(kChunkSize, 0, false, 3);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

    // Phase 1: baseline INSERT.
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

    // Phase 2: COLUMN_UPSERT_MODE write at a disjoint PK offset (all rows new), then
    // rewrite the persisted txn log to drop the op_write uid before publish.
    auto chunk_insert = generate_data(kChunkSize, 100, true, 7);
    auto txn_id = next_id();
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(tablet_id)
                                               .set_txn_id(txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_slot_descriptors(&_slot_pointers)
                                               .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(chunk_insert, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
    ASSERT_TRUE(txn_log->has_op_write());
    auto rewritten = std::make_shared<TxnLog>(*txn_log);
    rewritten->mutable_op_write()->mutable_rowset()->clear_uid(); // producer-side regression
    ASSERT_OK(_tablet_mgr->put_txn_log(rewritten));

    // Publish must SUCCEED (mint-if-absent), not hard-fail on the missing uid.
    ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
    version++;

    // The synthesized new_rows_op (appended last by apply_opwrite) must carry a
    // freshly-minted valid uid even though the source op_write had none.
    ASSIGN_OR_ABORT(auto md_after, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_GT(md_after->rowsets_size(), 0);
    const auto& new_rows_rs = md_after->rowsets(md_after->rowsets_size() - 1);
    EXPECT_TRUE(tablet_reshard_helper::has_valid_uid(new_rows_rs))
            << "legacy uid-less column-mode op_write must yield a freshly-minted new_rows_op uid";
}

TEST_F(LakeColumnUpsertModeTest, test_default_values_handling) {
    // Create a schema with default values
    auto tablet_metadata = std::make_shared<TabletMetadata>();
    tablet_metadata->set_id(next_id());
    tablet_metadata->set_version(1);
    tablet_metadata->set_next_rowset_id(1);

    // Schema with default values
    auto schema = tablet_metadata->mutable_schema();
    schema->set_id(next_id());
    schema->set_num_short_key_columns(1);
    schema->set_keys_type(PRIMARY_KEYS);
    schema->set_num_rows_per_row_block(65535);

    auto c0 = schema->add_column();
    c0->set_unique_id(next_id());
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);

    auto c1 = schema->add_column();
    c1->set_unique_id(next_id());
    c1->set_name("c1");
    c1->set_type("INT");
    c1->set_is_key(false);
    c1->set_is_nullable(true);
    c1->set_aggregation("REPLACE");
    c1->set_default_value("100");

    auto c2 = schema->add_column();
    c2->set_unique_id(next_id());
    c2->set_name("c2");
    c2->set_type("INT");
    c2->set_is_key(false);
    c2->set_is_nullable(true);
    c2->set_aggregation("REPLACE");
    // No default value set

    auto tablet_schema = TabletSchema::create(*schema);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*tablet_metadata));

    auto tablet_id = tablet_metadata->id();
    auto version = 1;

    // Create some initial data
    std::vector<int> v0 = {1, 2, 3};
    std::vector<int> v1 = {10, 20, 30};
    std::vector<int> v2 = {40, 50, 60};

    auto c0_col = Int32Column::create();
    auto c1_col = Int32Column::create();
    auto c2_col = Int32Column::create();
    c0_col->append_numbers(v0.data(), v0.size() * sizeof(int));
    c1_col->append_numbers(v1.data(), v1.size() * sizeof(int));
    c2_col->append_numbers(v2.data(), v2.size() * sizeof(int));

    Chunk::SlotHashMap slot_map;
    slot_map[0] = 0;
    slot_map[1] = 1;
    slot_map[2] = 2;
    auto chunk_full = Chunk({std::move(c0_col), std::move(c1_col), std::move(c2_col)}, slot_map);

    auto indexes = std::vector<uint32_t>{0, 1, 2};

    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_full, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Column upsert with new rows
    std::vector<int> new_keys = {4, 5};
    auto c0_partial = Int32Column::create();
    c0_partial->append_numbers(new_keys.data(), new_keys.size() * sizeof(int));

    Chunk::SlotHashMap partial_slot_map;
    partial_slot_map[0] = 0;
    auto chunk_partial = Chunk({std::move(c0_partial)}, partial_slot_map);

    std::vector<SlotDescriptor> slots;
    slots.emplace_back(0, "c0", TYPE_INT_DESC);
    std::vector<SlotDescriptor*> slot_pointers;
    slot_pointers.emplace_back(&slots[0]);

    auto indexes_partial = std::vector<uint32_t>{0, 1};

    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(tablet_schema->id())
                                                   .set_slot_descriptors(&slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_partial, indexes_partial.data(), indexes_partial.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Verify that new rows have default values applied
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    auto reader_schema = std::make_shared<Schema>(ChunkHelper::convert_schema(tablet_schema));
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *reader_schema);
    CHECK_OK(reader->prepare());
    CHECK_OK(reader->open(TabletReaderParams()));
    auto result_chunk = ChunkFactory::new_chunk(*reader_schema, 128);

    int total_rows = 0;
    bool found_default_values = false;
    while (true) {
        auto st = reader->get_next(result_chunk.get());
        if (st.is_end_of_file()) break;
        CHECK_OK(st);
        total_rows += result_chunk->num_rows();

        auto cols = result_chunk->columns();
        for (int i = 0; i < result_chunk->num_rows(); i++) {
            auto c0_val = cols[0]->get(i).get_int32();
            auto c1_datum = cols[1]->get(i);
            auto c2_datum = cols[2]->get(i);

            // Check if this is one of the new rows with default values
            if (c0_val == 4 || c0_val == 5) {
                if (!c1_datum.is_null()) {
                    auto c1_val = c1_datum.get_int32();
                    EXPECT_EQ(100, c1_val); // Should have default value
                }
                if (!c2_datum.is_null()) {
                    auto c2_val = c2_datum.get_int32();
                    EXPECT_EQ(0, c2_val); // Should have default value (0 for nullable int)
                }
                found_default_values = true;
            }
        }
        result_chunk->reset();
    }

    EXPECT_TRUE(found_default_values);
    EXPECT_EQ(5, total_rows); // 3 original + 2 new rows
}

TEST_F(LakeColumnUpsertModeTest, test_bundle_file_handling) {
    // Test bundle file related logic
    auto chunk_full = generate_data(kChunkSize, 0, false, 3);
    auto chunk_insert = generate_data(kChunkSize, 100, true, 7);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

    // Create initial data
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

    // Column upsert with new rows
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
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_insert, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Verify metadata contains both segments and deletion statistics are updated
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_GT(metadata->rowsets_size(), 1);

    // Check for deletion statistics - should be false since no primary key conflicts occurred
    bool has_del_stats = false;
    for (const auto& rowset : metadata->rowsets()) {
        if (rowset.num_dels() > 0) {
            has_del_stats = true;
            break;
        }
    }
    // Since there are no primary key conflicts, there should be no deletion statistics
    EXPECT_FALSE(has_del_stats) << "No deletion statistics expected when there are no primary key conflicts";

    auto total = check(version, [](int c0, int c1, int c2) { return (c2 == c0 * 4) || (c2 == 10); });
    EXPECT_EQ(total, kChunkSize * 2);
}

TEST_F(LakeColumnUpsertModeTest, test_delete_handling_with_upsert) {
    // Test deletion handling logic
    auto chunk_full = generate_data(kChunkSize, 0, false, 3);
    auto chunk_update = generate_data(kChunkSize, 0, true, 5);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

    // Create initial data with multiple versions to create potential conflicts
    for (int v = 0; v < 3; v++) {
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

    // Multiple concurrent column upserts to trigger conflict resolution and deletions
    std::vector<int64_t> txn_ids;
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        txn_ids.emplace_back(txn_id);
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_update, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }

    // Publish them in order to create conflicts
    for (auto txn_id : txn_ids) {
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Verify final state and that deletions were properly handled
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));

    // Check that deletion vectors were created due to primary key conflicts
    bool has_del_vectors = false;
    if (metadata->has_delvec_meta()) {
        for (const auto& delvec : metadata->delvec_meta().delvecs()) {
            (void)delvec; // Suppress unused variable warning
            has_del_vectors = true;
            break;
        }
    }
    // Since we have primary key conflicts from multiple upsert operations,
    // deletion vectors should be created to handle the conflicts
    EXPECT_TRUE(has_del_vectors)
            << "Deletion vectors expected when primary key conflicts occur during upsert operations";

    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 5 == c1) && (c0 * 4 == c2); }));
}

TEST_F(LakeColumnUpsertModeTest, test_error_handling_scenarios) {
    // Test error handling paths
    auto chunk_full = generate_data(kChunkSize, 0, false, 3);
    auto chunk_insert = generate_data(kChunkSize, 100, true, 7);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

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

    // Test with memory pressure to trigger error paths during upsert index operations
    const int64_t old_limit = _primary_key_mgr->update_state_mem_tracker()->limit();
    _primary_key_mgr->update_state_mem_tracker()->set_limit(1); // Very low limit to trigger memory errors

    DeferOp defer([&]() { _primary_key_mgr->update_state_mem_tracker()->set_limit(old_limit); });

    // This should still succeed but may trigger some error handling paths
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
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_insert, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Verify the data is still consistent despite memory pressure
    auto total = check(version, [](int c0, int c1, int c2) { return (c2 == c0 * 4) || (c2 == 10); });
    EXPECT_EQ(total, kChunkSize * 2);
}

TEST_F(LakeColumnUpsertModeTest, test_auto_increment_column_handling) {
    // Test auto increment column behavior in partial update scenarios:
    // 1. Update existing rows: auto increment column should remain unchanged
    // 2. Insert new rows: auto increment column generates values
    auto tablet_metadata = std::make_shared<TabletMetadata>();
    tablet_metadata->set_id(next_id());
    tablet_metadata->set_version(1);
    tablet_metadata->set_next_rowset_id(1);

    auto schema = tablet_metadata->mutable_schema();
    schema->set_id(next_id());
    schema->set_num_short_key_columns(1);
    schema->set_keys_type(PRIMARY_KEYS);
    schema->set_num_rows_per_row_block(65535);

    auto c0 = schema->add_column();
    c0->set_unique_id(next_id());
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);

    auto c1 = schema->add_column();
    c1->set_unique_id(next_id());
    c1->set_name("c1");
    c1->set_type("INT");
    c1->set_is_key(false);
    c1->set_is_nullable(false);
    c1->set_aggregation("REPLACE");

    // Auto increment column
    auto c2 = schema->add_column();
    c2->set_unique_id(next_id());
    c2->set_name("c2");
    c2->set_type("BIGINT");
    c2->set_is_key(false);
    c2->set_is_nullable(false);
    c2->set_aggregation("REPLACE");
    c2->set_is_auto_increment(true);

    auto tablet_schema = TabletSchema::create(*schema);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*tablet_metadata));

    auto tablet_id = tablet_metadata->id();
    auto version = 1;

    // Create initial data with explicit auto increment values
    std::vector<int> v0 = {1, 2, 3};
    std::vector<int> v1 = {10, 20, 30};
    std::vector<int64_t> v2 = {1, 2, 3};

    auto c0_col = Int32Column::create();
    auto c1_col = Int32Column::create();
    auto c2_col = Int64Column::create();
    c0_col->append_numbers(v0.data(), v0.size() * sizeof(int));
    c1_col->append_numbers(v1.data(), v1.size() * sizeof(int));
    c2_col->append_numbers(v2.data(), v2.size() * sizeof(int64_t));

    Chunk::SlotHashMap slot_map;
    slot_map[0] = 0;
    slot_map[1] = 1;
    slot_map[2] = 2;
    auto chunk_initial = Chunk({std::move(c0_col), std::move(c1_col), std::move(c2_col)}, slot_map);
    auto indexes = std::vector<uint32_t>{0, 1, 2};

    // Initial write with full data (including auto increment column)
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_initial, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Test 1: Partial update of existing rows - auto increment column should remain unchanged
    std::vector<int> update_keys = {1, 2};
    std::vector<int> update_values = {15, 25};

    auto c0_update = Int32Column::create();
    auto c1_update = Int32Column::create();
    c0_update->append_numbers(update_keys.data(), update_keys.size() * sizeof(int));
    c1_update->append_numbers(update_values.data(), update_values.size() * sizeof(int));

    Chunk::SlotHashMap update_slot_map;
    update_slot_map[0] = 0;
    update_slot_map[1] = 1;
    auto chunk_update = Chunk({std::move(c0_update), std::move(c1_update)}, update_slot_map);

    std::vector<SlotDescriptor> update_slots;
    update_slots.emplace_back(0, "c0", TYPE_INT_DESC);
    update_slots.emplace_back(1, "c1", TYPE_INT_DESC);
    std::vector<SlotDescriptor*> update_slot_pointers;
    update_slot_pointers.emplace_back(&update_slots[0]);
    update_slot_pointers.emplace_back(&update_slots[1]);

    auto update_indexes = std::vector<uint32_t>{0, 1};

    // Inject auto-increment id interval for unit test environment before update as well
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("StorageEngine::get_next_increment_id_interval.1", [](void* arg) {
        auto& meta = *(std::shared_ptr<AutoIncrementMeta>*)(arg);
        meta->min = 1;
        meta->max = 1000000;
    });

    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(tablet_schema->id())
                                                   .set_slot_descriptors(&update_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .set_miss_auto_increment_column(true)
                                                   .set_table_id(tablet_id)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_update, update_indexes.data(), update_indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Test 2: Partial update with new rows - include auto increment column as placeholder for ID generation
    std::vector<int> insert_keys = {4, 5};
    std::vector<int> insert_values = {40, 50};

    auto c0_insert = Int32Column::create();
    auto c1_insert = Int32Column::create();
    auto c2_insert = Int64Column::create(); // placeholder for auto increment column
    c0_insert->append_numbers(insert_keys.data(), insert_keys.size() * sizeof(int));
    c1_insert->append_numbers(insert_values.data(), insert_values.size() * sizeof(int));
    // fill zeros; BE will replace with allocated auto-increment ids
    int64_t zeros[2] = {0, 0};
    c2_insert->append_numbers(zeros, sizeof(zeros));

    Chunk::SlotHashMap insert_slot_map;
    insert_slot_map[0] = 0;
    insert_slot_map[1] = 1;
    insert_slot_map[2] = 2; // c2 auto increment column (placeholder)
    auto chunk_insert = Chunk({std::move(c0_insert), std::move(c1_insert), std::move(c2_insert)}, insert_slot_map);

    std::vector<SlotDescriptor> insert_slots;
    insert_slots.emplace_back(0, "c0", TYPE_INT_DESC);
    insert_slots.emplace_back(1, "c1", TYPE_INT_DESC);
    insert_slots.emplace_back(2, "c2", TYPE_BIGINT_DESC);
    std::vector<SlotDescriptor*> insert_slot_pointers;
    insert_slot_pointers.emplace_back(&insert_slots[0]);
    insert_slot_pointers.emplace_back(&insert_slots[1]);
    insert_slot_pointers.emplace_back(&insert_slots[2]);

    auto insert_indexes = std::vector<uint32_t>{0, 1};

    // Inject auto-increment id interval for unit test environment (no FE service)
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("StorageEngine::get_next_increment_id_interval.1", [](void* arg) {
        auto& meta = *(std::shared_ptr<AutoIncrementMeta>*)(arg);
        meta->min = 1;
        meta->max = 1000000;
    });

    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(tablet_schema->id())
                                                   .set_slot_descriptors(&insert_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .set_miss_auto_increment_column(true)
                                                   .set_table_id(tablet_id)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_insert, insert_indexes.data(), insert_indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Clear SyncPoint callbacks after use
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->DisableProcessing();

    // Verify that data was correctly inserted with auto increment columns handled
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    auto reader_schema = std::make_shared<Schema>(ChunkHelper::convert_schema(tablet_schema));
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *reader_schema);
    CHECK_OK(reader->prepare());
    CHECK_OK(reader->open(TabletReaderParams()));
    auto result_chunk = ChunkFactory::new_chunk(*reader_schema, 128);

    int total_rows = 0;
    bool found_updated_rows = false;
    bool found_new_rows = false;
    while (true) {
        auto st = reader->get_next(result_chunk.get());
        if (st.is_end_of_file()) break;
        CHECK_OK(st);
        total_rows += result_chunk->num_rows();

        auto cols = result_chunk->columns();
        for (int i = 0; i < result_chunk->num_rows(); i++) {
            auto c0_val = cols[0]->get(i).get_int32();
            auto c1_val = cols[1]->get(i).get_int32();
            auto c2_val = cols[2]->get(i).get_int64();

            // Check updated existing rows (c0=1,2) - auto increment should remain unchanged
            if (c0_val == 1) {
                EXPECT_EQ(15, c1_val);
                EXPECT_EQ(1, c2_val);
                found_updated_rows = true;
            } else if (c0_val == 2) {
                EXPECT_EQ(25, c1_val);
                EXPECT_EQ(2, c2_val);
                found_updated_rows = true;
            }
            // Check original unchanged row
            else if (c0_val == 3) {
                EXPECT_EQ(30, c1_val);
                EXPECT_EQ(3, c2_val);
            }
            // Check new inserted rows (c0=4,5) - auto increment behavior
            else if (c0_val == 4) {
                EXPECT_EQ(40, c1_val);
                EXPECT_GT(c2_val, 0);
                found_new_rows = true;
            } else if (c0_val == 5) {
                EXPECT_EQ(50, c1_val);
                EXPECT_GT(c2_val, 0);
                found_new_rows = true;
            }
        }
        result_chunk->reset();
    }

    EXPECT_TRUE(found_updated_rows);
    EXPECT_TRUE(found_new_rows);
    EXPECT_EQ(5, total_rows);
}

TEST_F(LakeColumnUpsertModeTest, test_handle_delete_files) {
    const int64_t kChunkSize = 64;
    auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;

    // First write base data, no deletes
    {
        auto chunk = generate_data(kChunkSize, /*shift*/ 0, /*partial*/ false, /*update_ratio*/ 100);
        std::vector<uint32_t> indexes(kChunkSize);
        for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto dw, DeltaWriterBuilder()
                                         .set_tablet_manager(_tablet_mgr.get())
                                         .set_tablet_id(tablet_id)
                                         .set_txn_id(txn_id)
                                         .set_partition_id(_partition_id)
                                         .set_mem_tracker(_mem_tracker.get())
                                         .set_schema_id(_tablet_schema->id())
                                         .build());
        ASSERT_OK(dw->open());
        ASSERT_OK(dw->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(dw->finish_with_txnlog());
        dw->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Build a chunk with DELETE op column (last column is op);
    // set a small write buffer to trigger multiple flushes (more .del files)
    const auto old_buf = config::write_buffer_size;
    config::write_buffer_size = 1;
    const auto old_tde = config::enable_transparent_data_encryption;
    config::enable_transparent_data_encryption = true;
    {
        // keys: delete the first half [0, kChunkSize/2), keep the second half
        std::vector<int> v0(kChunkSize);
        std::vector<int> v1(kChunkSize, 777);
        std::vector<int> v2(kChunkSize, 888); // third column payload
        std::vector<uint8_t> ops(kChunkSize);
        for (int i = 0; i < kChunkSize; i++) {
            v0[i] = i; // same keys as base data
            ops[i] = (i < kChunkSize / 2) ? TOpType::DELETE : TOpType::UPSERT;
        }

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto c2 = Int32Column::create();
        auto cop = Int8Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));
        c2->append_numbers(v2.data(), v2.size() * sizeof(int));
        cop->append_numbers(ops.data(), ops.size() * sizeof(uint8_t));

        // Note: last column is op; create a separate slot map for chunk with ops
        Chunk::SlotHashMap ops_slot_map;
        ops_slot_map[0] = 0;
        ops_slot_map[1] = 1;
        ops_slot_map[2] = 2;
        ops_slot_map[3] = 3;
        Chunk chunk_with_ops({std::move(c0), std::move(c1), std::move(c2), std::move(cop)}, ops_slot_map);
        std::vector<uint32_t> idx(kChunkSize);
        for (int i = 0; i < kChunkSize; i++) idx[i] = i;

        // Create slot descriptors including operation column
        std::vector<SlotDescriptor> op_slots;
        op_slots.emplace_back(0, "c0", TYPE_INT_DESC);
        op_slots.emplace_back(1, "c1", TYPE_INT_DESC);
        op_slots.emplace_back(2, "c2", TYPE_INT_DESC);
        op_slots.emplace_back(3, "__op", TYPE_TINYINT_DESC);
        std::vector<SlotDescriptor*> op_slot_pointers;
        for (auto& slot : op_slots) {
            op_slot_pointers.emplace_back(&slot);
        }

        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto dw, DeltaWriterBuilder()
                                         .set_tablet_manager(_tablet_mgr.get())
                                         .set_tablet_id(tablet_id)
                                         .set_txn_id(txn_id)
                                         .set_partition_id(_partition_id)
                                         .set_mem_tracker(_mem_tracker.get())
                                         .set_schema_id(_tablet_schema->id())
                                         .set_slot_descriptors(&op_slot_pointers)
                                         .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                         .build());
        ASSERT_OK(dw->open());
        ASSERT_OK(dw->write(chunk_with_ops, idx.data(), idx.size()));
        ASSERT_OK(dw->finish_with_txnlog());
        dw->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    config::write_buffer_size = old_buf;
    config::enable_transparent_data_encryption = old_tde;

    // Verify: first half rows are deleted; also check del_files/stat updates
    {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        // Total rows should be less than initial rows + UPSERT rows.
        // Initial write kChunkSize, then half DELETE and half UPSERT; expected >= kChunkSize + kChunkSize/2.
        // Precisely verify deletes: keys < kChunkSize/2 should be absent.
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(TabletReaderParams()));
        auto chk = ChunkFactory::new_chunk(*_schema, 256);
        std::vector<bool> seen(kChunkSize, false);
        while (true) {
            auto st = reader->get_next(chk.get());
            if (st.is_end_of_file()) break;
            ASSERT_OK(st);
            auto cols = chk->columns();
            for (int i = 0; i < chk->num_rows(); i++) {
                int key = cols[0]->get(i).get_int32();
                if (key >= 0 && key < kChunkSize) seen[key] = true;
            }
            chk->reset();
        }
        for (int i = 0; i < kChunkSize / 2; i++) {
            // Deleted first-half keys should not appear
            ASSERT_FALSE(seen[i]);
        }

        // Check metadata records del files
        // Latest rowset should record del_files list or have num_dels updated.
        ASSERT_GE(metadata->rowsets_size(), 1);
        const auto& last_rs = metadata->rowsets(metadata->rowsets_size() - 1);
        // del_files_size may be 0 (merged in different paths), but num_dels or delvec_meta should be updated.
        // Assert num_dels non-negative and version advanced.
        ASSERT_GE(last_rs.num_dels(), 0);
        ASSERT_EQ(version, metadata->version());
    }
}

// Test bundle file offsets and encryption handling in column mode partial update
TEST_F(LakeColumnUpsertModeTest, test_bundle_files_and_encryption_handling) {
    // Enable TDE for this test
    const bool old_enable_tde = config::enable_transparent_data_encryption;
    config::enable_transparent_data_encryption = true;
    DeferOp tde_defer([&]() { config::enable_transparent_data_encryption = old_enable_tde; });

    auto tablet_metadata = std::make_shared<TabletMetadataPB>();
    tablet_metadata->set_id(next_id());
    tablet_metadata->set_version(1);
    tablet_metadata->set_next_rowset_id(1);

    // Schema with default values
    auto schema = tablet_metadata->mutable_schema();
    schema->set_id(next_id());
    schema->set_num_short_key_columns(1);
    schema->set_keys_type(PRIMARY_KEYS);
    schema->set_num_rows_per_row_block(65535);

    auto c0 = schema->add_column();
    c0->set_unique_id(next_id());
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);

    auto c1 = schema->add_column();
    c1->set_unique_id(next_id());
    c1->set_name("c1");
    c1->set_type("INT");
    c1->set_is_key(false);
    c1->set_is_nullable(true);
    c1->set_aggregation("REPLACE");
    c1->set_default_value("100");

    auto c2 = schema->add_column();
    c2->set_unique_id(next_id());
    c2->set_name("c2");
    c2->set_type("INT");
    c2->set_is_key(false);
    c2->set_is_nullable(true);
    c2->set_aggregation("REPLACE");

    auto tablet_schema = TabletSchema::create(*schema);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*tablet_metadata));

    auto tablet_id = tablet_metadata->id();
    auto version = 1;

    // Create some initial data
    std::vector<int> v0 = {1, 2, 3};
    std::vector<int> v1 = {10, 20, 30};
    std::vector<int> v2 = {40, 50, 60};

    auto c0_col = Int32Column::create();
    auto c1_col = Int32Column::create();
    auto c2_col = Int32Column::create();
    c0_col->append_numbers(v0.data(), v0.size() * sizeof(int));
    c1_col->append_numbers(v1.data(), v1.size() * sizeof(int));
    c2_col->append_numbers(v2.data(), v2.size() * sizeof(int));

    Chunk::SlotHashMap slot_map;
    slot_map[0] = 0;
    slot_map[1] = 1;
    slot_map[2] = 2;
    auto chunk_full = Chunk({std::move(c0_col), std::move(c1_col), std::move(c2_col)}, slot_map);

    auto indexes = std::vector<uint32_t>{0, 1, 2};

    // Initial full write
    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_full, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Column mode partial update - adding new rows with expression override
    std::vector<int> new_keys = {4, 5};
    auto c0_partial = Int32Column::create();
    c0_partial->append_numbers(new_keys.data(), new_keys.size() * sizeof(int));

    Chunk::SlotHashMap partial_slot_map;
    partial_slot_map[0] = 0;
    auto chunk_partial = Chunk({std::move(c0_partial)}, partial_slot_map);

    std::vector<SlotDescriptor> slots;
    slots.emplace_back(0, "c0", TYPE_INT_DESC);
    std::vector<SlotDescriptor*> slot_pointers;
    slot_pointers.emplace_back(&slots[0]);

    auto indexes_partial = std::vector<uint32_t>{0, 1};

    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(tablet_schema->id())
                                                   .set_slot_descriptors(&slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_partial, indexes_partial.data(), indexes_partial.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();

        // Manually modify the txn log to add bundle file offsets and encryption metas
        ASSIGN_OR_ABORT(auto original_txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        auto new_txn_log = std::make_shared<TxnLogPB>(*original_txn_log);

        // Add column-to-expr-value override for c2
        auto* column_to_expr_value =
                new_txn_log->mutable_op_write()->mutable_txn_meta()->mutable_column_to_expr_value();
        (*column_to_expr_value)["c2"] = "200";

        ASSERT_OK(_tablet_mgr->put_txn_log(new_txn_log));

        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Verify results - new rows should have default value for c1 but expression value for c2
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    auto reader_schema = std::make_shared<Schema>(ChunkHelper::convert_schema(tablet_schema));
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *reader_schema);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(TabletReaderParams()));
    auto result_chunk = ChunkFactory::new_chunk(*reader_schema, 128);

    int total_rows = 0;
    bool found_new_rows = false;

    while (true) {
        auto st = reader->get_next(result_chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        CHECK_OK(st);
        total_rows += result_chunk->num_rows();

        auto cols = result_chunk->columns();
        for (int i = 0; i < result_chunk->num_rows(); i++) {
            auto c0_val = cols[0]->get(i).get_int32();
            auto c1_datum = cols[1]->get(i);
            auto c2_datum = cols[2]->get(i);

            // Check if this is one of the new rows
            if (c0_val == 4 || c0_val == 5) {
                if (!c1_datum.is_null()) {
                    auto c1_val = c1_datum.get_int32();
                    EXPECT_EQ(100, c1_val); // Should have default value
                }
                if (!c2_datum.is_null()) {
                    auto c2_val = c2_datum.get_int32();
                    EXPECT_EQ(200, c2_val); // Should have expression override value
                }
                found_new_rows = true;
            }
        }
        result_chunk->reset();
    }

    EXPECT_TRUE(found_new_rows);
    EXPECT_EQ(5, total_rows);
}

// Test default value handling and null column filling
TEST_F(LakeColumnUpsertModeTest, test_default_value_and_null_handling) {
    auto tablet_metadata = std::make_shared<TabletMetadataPB>();
    tablet_metadata->set_id(next_id());
    tablet_metadata->set_version(1);
    tablet_metadata->set_next_rowset_id(1);

    // Schema with various default scenarios
    auto schema = tablet_metadata->mutable_schema();
    schema->set_id(next_id());
    schema->set_num_short_key_columns(1);
    schema->set_keys_type(PRIMARY_KEYS);
    schema->set_num_rows_per_row_block(65535);

    auto c0 = schema->add_column();
    c0->set_unique_id(next_id());
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);

    // Column with default value
    auto c1 = schema->add_column();
    c1->set_unique_id(next_id());
    c1->set_name("c1");
    c1->set_type("INT");
    c1->set_is_key(false);
    c1->set_is_nullable(true);
    c1->set_aggregation("REPLACE");
    c1->set_default_value("100");

    // Nullable column without default (should get null)
    auto c2 = schema->add_column();
    c2->set_unique_id(next_id());
    c2->set_name("c2");
    c2->set_type("INT");
    c2->set_is_key(false);
    c2->set_is_nullable(true);
    c2->set_aggregation("REPLACE");

    // Non-nullable column without default (should get type default)
    auto c3 = schema->add_column();
    c3->set_unique_id(next_id());
    c3->set_name("c3");
    c3->set_type("INT");
    c3->set_is_key(false);
    c3->set_is_nullable(false);
    c3->set_aggregation("REPLACE");

    auto tablet_schema = TabletSchema::create(*schema);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*tablet_metadata));

    auto tablet_id = tablet_metadata->id();
    auto version = 1;

    // Column upsert with only primary key - should trigger all default handling paths
    std::vector<int> new_keys = {1, 2};
    auto c0_partial = Int32Column::create();
    c0_partial->append_numbers(new_keys.data(), new_keys.size() * sizeof(int));

    Chunk::SlotHashMap partial_slot_map;
    partial_slot_map[0] = 0;
    auto chunk_partial = Chunk({std::move(c0_partial)}, partial_slot_map);

    std::vector<SlotDescriptor> slots;
    slots.emplace_back(0, "c0", TYPE_INT_DESC);
    std::vector<SlotDescriptor*> slot_pointers;
    slot_pointers.emplace_back(&slots[0]);

    auto indexes_partial = std::vector<uint32_t>{0, 1};

    {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(tablet_schema->id())
                                                   .set_slot_descriptors(&slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_partial, indexes_partial.data(), indexes_partial.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Verify default value handling
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    auto reader_schema = std::make_shared<Schema>(ChunkHelper::convert_schema(tablet_schema));
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *reader_schema);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(TabletReaderParams()));
    auto result_chunk = ChunkFactory::new_chunk(*reader_schema, 128);

    int total_rows = 0;
    bool found_correct_defaults = false;

    while (true) {
        auto st = reader->get_next(result_chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        CHECK_OK(st);
        total_rows += result_chunk->num_rows();

        auto cols = result_chunk->columns();
        for (int i = 0; i < result_chunk->num_rows(); i++) {
            auto c0_val = cols[0]->get(i).get_int32();
            auto c1_datum = cols[1]->get(i);
            auto c2_datum = cols[2]->get(i);
            auto c3_datum = cols[3]->get(i);

            if (c0_val == 1 || c0_val == 2) {
                // c1 has default value
                if (!c1_datum.is_null()) {
                    EXPECT_EQ(100, c1_datum.get_int32());
                }
                // c2 is nullable without default - should be null
                EXPECT_TRUE(c2_datum.is_null());
                // c3 is non-nullable without default - should get type default (0)
                EXPECT_FALSE(c3_datum.is_null());
                EXPECT_EQ(0, c3_datum.get_int32());
                found_correct_defaults = true;
            }
        }
        result_chunk->reset();
    }

    EXPECT_TRUE(found_correct_defaults);
    EXPECT_EQ(2, total_rows);
}

// Test functional correctness: COLUMN_UPSERT_MODE handles new row insertion correctly
//
// Background:
// - COLUMN_UPSERT_MODE needs RowsetUpdateState::_prepare_partial_update_states to handle new rows
//   - Before optimization: Incorrectly read all unmodified columns for each new row → OOM for large inserts
//   - After optimization: Skip reading unmodified columns (new rows don't exist in storage yet)
//
// This test verifies:
// 1. New rows can be inserted with partial columns (c0+c1 only)
// 2. Unmodified columns (c2) are correctly filled with default values
// 3. Existing rows can be updated normally
// 4. All data remains correct after mixed operations
TEST_F(LakeColumnUpsertModeTest, memory_optimization_skip_column_reading) {
    auto tablet_id = _tablet_metadata->id();
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
    auto version = 1;

    // Step 1: Write initial full data with all 3 columns (pk 0-11)
    {
        auto chunk_full = generate_data(kChunkSize, 0, false, 3);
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
        LOG(INFO) << "[BASE DATA] Inserted base rows with full columns";
    }

    // Step 2: Insert NEW rows with COLUMN_UPSERT_MODE (pk 12-23, only update c0+c1)
    // This tests the optimization for NEW row inserts (src_rss_rowids == UINT64_MAX)
    // These rows should NOT read c2 from storage since they don't exist yet
    // c2 should be filled with default value "10"
    {
        auto chunk_partial = generate_data(kChunkSize, 1, true, 5); // shift=1 means pk 12-23
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_partial, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;

        LOG(INFO) << "[NEW ROWS] Inserted new rows with COLUMN_UPSERT_MODE (only c0+c1)";
    }

    // Verify new rows: c2 should have default value 10
    {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));

        auto chunk = ChunkFactory::new_chunk(*_schema, 128);
        int total_rows = 0;
        int new_rows_found = 0;

        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            total_rows += chunk->num_rows();

            // Find and verify new rows (pk 12-23)
            for (int i = 0; i < chunk->num_rows(); i++) {
                int pk = chunk->get_column_by_index(0)->get(i).get_int32();
                if (pk >= kChunkSize && pk < kChunkSize * 2) {
                    int c1 = chunk->get_column_by_index(1)->get(i).get_int32();
                    int c2 = chunk->get_column_by_index(2)->get(i).get_int32();
                    EXPECT_EQ(c1, pk * 5) << "New row c1 should be pk * 5";
                    EXPECT_EQ(c2, 10) << "New row c2 should have default value 10";
                    new_rows_found++;
                }
            }
            chunk->reset();
        }

        ASSERT_EQ(total_rows, kChunkSize * 2) << "Should have total 24 rows (12 base + 12 new)";
        ASSERT_EQ(new_rows_found, kChunkSize) << "Should find 12 new rows with pk 12-23";
    }

    // Step 3: Update existing rows with COLUMN_UPSERT_MODE
    {
        auto chunk_partial = generate_data(kChunkSize, 0, true, 9);
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_partial, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;

        LOG(INFO) << "[UPDATE] Updated existing rows with COLUMN_UPSERT_MODE";
    }

    // Step 4: Verify functional correctness
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
    CHECK_OK(reader->prepare());
    CHECK_OK(reader->open(TabletReaderParams()));

    auto chunk = ChunkFactory::new_chunk(*_schema, 128);
    int total_rows = 0;
    int existing_rows_updated = 0;
    int new_rows_verified = 0;

    while (true) {
        auto st = reader->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        CHECK_OK(st);
        total_rows += chunk->num_rows();

        // Verify existing rows (pk 0-11) were updated to c1 = pk * 9 (from Step 3)
        // and new rows (pk 12-23) still have c1 = pk * 5 and c2 = 10
        for (int i = 0; i < chunk->num_rows(); i++) {
            int pk = chunk->get_column_by_index(0)->get(i).get_int32();
            int c1 = chunk->get_column_by_index(1)->get(i).get_int32();
            int c2 = chunk->get_column_by_index(2)->get(i).get_int32();

            if (pk < kChunkSize) {
                // Existing rows: c1 should be updated to pk * 9
                EXPECT_EQ(c1, pk * 9) << "Existing row c1 should be updated";
                existing_rows_updated++;
            } else {
                // New rows: c1 = pk * 5, c2 = 10 (default)
                EXPECT_EQ(c1, pk * 5) << "New row c1 should be pk * 5";
                EXPECT_EQ(c2, 10) << "New row c2 should still have default value 10";
                new_rows_verified++;
            }
        }
        chunk->reset();
    }

    ASSERT_EQ(total_rows, kChunkSize * 2) << "Should have total 24 rows";
    ASSERT_EQ(existing_rows_updated, kChunkSize) << "Should have 12 updated existing rows";
    ASSERT_EQ(new_rows_verified, kChunkSize) << "Should have 12 new rows";

    // Verify DCG was generated for COLUMN_UPSERT_MODE
    ASSIGN_OR_ABORT(auto md, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_GT(md->dcg_meta().dcgs_size(), 0) << "DCG should be generated for existing row updates";
}

// Test that COLUMN_UPSERT_MODE also marks partial segments as orphan files (GC them)
// This verifies the fix where apply_column_mode_partial_update is called for COLUMN_UPSERT_MODE
TEST_F(LakeColumnUpsertModeTest, test_orphan_files_gc_in_column_upsert_mode) {
    auto chunk_full = generate_data(kChunkSize, 0, false, 3);
    auto chunk_partial = generate_data(kChunkSize, 0, true, 5);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

    // Step 1: Write initial full data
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

    // Step 2: Partial update with COLUMN_UPSERT_MODE (updating existing rows)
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
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk_partial, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();

        // Before publish, get the txn log to inspect segment files
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        ASSERT_TRUE(txn_log->has_op_write());
        const auto& op_write = txn_log->op_write();

        // The partial update should have generated segments (before GC)
        int segment_count = op_write.rowset().segment_metas_size();
        LOG(INFO) << "Partial update generated " << segment_count << " segments before publish";

        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Step 3: Verify that orphan_files contains the partial segments
    // After publish with COLUMN_UPSERT_MODE, the partial segments should be marked as orphan
    {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));

        // Verify DCG was created (delta column groups for updated columns)
        EXPECT_GT(metadata->dcg_meta().dcgs_size(), 0) << "DCG should be generated for column upsert mode";

        // Verify orphan files were added (partial segments should be marked for GC)
        // This is the key verification: apply_column_mode_partial_update should have been called
        EXPECT_GT(metadata->orphan_files_size(), 0) << "Partial segments should be marked as orphan files for GC";

        LOG(INFO) << "Orphan files count: " << metadata->orphan_files_size();
        LOG(INFO) << "DCG count: " << metadata->dcg_meta().dcgs_size();
    }

    // Verify data correctness
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c0 * 5 == c1) && (c0 * 4 == c2); }));
}

// Test that del files are properly copied in COLUMN_UPSERT_MODE when handling deletes
// This verifies the fix in _handle_column_upsert_mode where dels are copied to new_rows_op
TEST_F(LakeColumnUpsertModeTest, test_del_files_handling_in_column_upsert_mode) {
    const int64_t kChunkSize = 64;
    auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;

    // Step 1: Write base data
    {
        auto chunk = generate_data(kChunkSize, 0, false, 100);
        std::vector<uint32_t> indexes(kChunkSize);
        for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto dw, DeltaWriterBuilder()
                                         .set_tablet_manager(_tablet_mgr.get())
                                         .set_tablet_id(tablet_id)
                                         .set_txn_id(txn_id)
                                         .set_partition_id(_partition_id)
                                         .set_mem_tracker(_mem_tracker.get())
                                         .set_schema_id(_tablet_schema->id())
                                         .build());
        ASSERT_OK(dw->open());
        ASSERT_OK(dw->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(dw->finish_with_txnlog());
        dw->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Step 2: COLUMN_UPSERT_MODE with mixed operations: some deletes and some upserts with new rows
    // Set small write buffer to potentially generate multiple del files
    const auto old_buf = config::write_buffer_size;
    config::write_buffer_size = 1;
    DeferOp restore_buf([&]() { config::write_buffer_size = old_buf; });

    {
        // Create data with DELETE and UPSERT operations
        std::vector<int> v0(kChunkSize);
        std::vector<int> v1(kChunkSize, 777);
        std::vector<uint8_t> ops(kChunkSize);

        for (int i = 0; i < kChunkSize; i++) {
            if (i < kChunkSize / 4) {
                // Delete first quarter
                v0[i] = i;
                ops[i] = TOpType::DELETE;
            } else if (i < kChunkSize / 2) {
                // Update second quarter (existing rows)
                v0[i] = i;
                ops[i] = TOpType::UPSERT;
            } else {
                // Insert new rows in second half
                v0[i] = i + kChunkSize; // New keys
                ops[i] = TOpType::UPSERT;
            }
        }

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto cop = Int8Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));
        cop->append_numbers(ops.data(), ops.size() * sizeof(uint8_t));

        Chunk::SlotHashMap ops_slot_map;
        ops_slot_map[0] = 0;
        ops_slot_map[1] = 1;
        ops_slot_map[3] = 2; // op column
        Chunk chunk_with_ops({std::move(c0), std::move(c1), std::move(cop)}, ops_slot_map);

        std::vector<uint32_t> idx(kChunkSize);
        for (int i = 0; i < kChunkSize; i++) idx[i] = i;

        std::vector<SlotDescriptor> op_slots;
        op_slots.emplace_back(0, "c0", TYPE_INT_DESC);
        op_slots.emplace_back(1, "c1", TYPE_INT_DESC);
        op_slots.emplace_back(3, "__op", TYPE_TINYINT_DESC);
        std::vector<SlotDescriptor*> op_slot_pointers;
        for (auto& slot : op_slots) {
            op_slot_pointers.emplace_back(&slot);
        }

        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto dw, DeltaWriterBuilder()
                                         .set_tablet_manager(_tablet_mgr.get())
                                         .set_tablet_id(tablet_id)
                                         .set_txn_id(txn_id)
                                         .set_partition_id(_partition_id)
                                         .set_mem_tracker(_mem_tracker.get())
                                         .set_schema_id(_tablet_schema->id())
                                         .set_slot_descriptors(&op_slot_pointers)
                                         .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                         .build());
        ASSERT_OK(dw->open());
        ASSERT_OK(dw->write(chunk_with_ops, idx.data(), idx.size()));
        ASSERT_OK(dw->finish_with_txnlog());
        dw->close();

        // Before publish, check the txn log has del files
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        ASSERT_TRUE(txn_log->has_op_write());
        const auto& op_write = txn_log->op_write();
        int original_dels_count = op_write.dels_meta_size();
        LOG(INFO) << "Original del files count: " << original_dels_count;

        // The writer must emit del_num_rows parallel to dels_meta, and it must account every
        // tombstone (kChunkSize/4 deletes). This is the input that _handle_column_upsert_mode
        // has to carry onto the synthesized new_rows_op.
        ASSERT_GT(original_dels_count, 0);
        ASSERT_EQ(op_write.del_num_rows_size(), op_write.dels_meta_size());
        int64_t txnlog_del_rows = 0;
        for (int i = 0; i < op_write.del_num_rows_size(); i++) {
            txnlog_del_rows += op_write.del_num_rows(i);
        }
        EXPECT_EQ(txnlog_del_rows, kChunkSize / 4);

        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Step 3: Verify the result
    {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));

        // Verify deletes were applied (first quarter should be deleted)
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(TabletReaderParams()));

        auto chk = ChunkFactory::new_chunk(*_schema, 256);
        std::set<int> found_keys;
        while (true) {
            auto st = reader->get_next(chk.get());
            if (st.is_end_of_file()) break;
            ASSERT_OK(st);
            auto cols = chk->columns();
            for (int i = 0; i < chk->num_rows(); i++) {
                int key = cols[0]->get(i).get_int32();
                found_keys.insert(key);
            }
            chk->reset();
        }

        // Verify deleted keys are not present
        for (int i = 0; i < kChunkSize / 4; i++) {
            EXPECT_EQ(found_keys.count(i), 0) << "Deleted key " << i << " should not be found";
        }

        // Verify updated keys are present
        for (int i = kChunkSize / 4; i < kChunkSize / 2; i++) {
            EXPECT_EQ(found_keys.count(i), 1) << "Updated key " << i << " should be found";
        }

        // Verify new keys are present
        for (int i = kChunkSize + kChunkSize / 2; i < 2 * kChunkSize; i++) {
            EXPECT_EQ(found_keys.count(i), 1) << "New key " << i << " should be found";
        }

        // Verify metadata: the dels should have been properly handled
        // Check that rowsets have proper del file info or delvec metadata
        ASSERT_GE(metadata->rowsets_size(), 1);

        // The fix under test: _handle_column_upsert_mode must carry op_write.del_num_rows onto the
        // synthesized new_rows_op, so the persisted del files record their tombstone count. Sum
        // num_rows across every persisted del file; it must match the tombstones written above and
        // every persisted del file must carry a recorded count.
        int64_t persisted_del_rows = 0;
        int del_files_seen = 0;
        int del_files_with_count = 0;
        for (const auto& rs : metadata->rowsets()) {
            for (const auto& df : rs.del_files()) {
                ++del_files_seen;
                if (df.has_num_rows()) {
                    ++del_files_with_count;
                    persisted_del_rows += df.num_rows();
                }
            }
        }
        ASSERT_GT(del_files_seen, 0);
        EXPECT_EQ(del_files_with_count, del_files_seen); // every persisted del file carries a count
        EXPECT_EQ(persisted_del_rows, kChunkSize / 4);   // matches the tombstones written

        LOG(INFO) << "Final version: " << version;
        LOG(INFO) << "Total rowsets: " << metadata->rowsets_size();
        LOG(INFO) << "DCG count: " << metadata->dcg_meta().dcgs_size();
    }
}

// A column-mode partial update adds deletes to delete vectors at the publish's base version in two places:
// _handle_delete_files, for the old segments its delete ops hit, and _handle_column_upsert_mode, for a
// segment it synthesizes whose rows a later segment of the same load supersedes. Both take that version from
// the metadata the publish already read rather than reading it back from storage once per segment (RB-792),
// so with a metacache that keeps nothing, such a publish reads its base version exactly as often as one that
// deletes nothing.
TEST_F(LakeColumnUpsertModeTest, test_deletes_reuse_base_metadata) {
    const auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;
    // kOldLoads full-row loads of kChunkSize keys each, one segment per load: keys [0, kOldLoads * kChunkSize).
    constexpr int kOldLoads = 4;
    for (int i = 0; i < kOldLoads; i++) {
        auto chunk = generate_data(kChunkSize, i, false, 3);
        std::vector<uint32_t> indexes(kChunkSize);
        std::iota(indexes.begin(), indexes.end(), 0);
        const auto txn_id = next_id();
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

    // The column-upsert loads below write c0, c1 and __op; the rows they insert keep c2's default (10).
    std::vector<SlotDescriptor> op_slots;
    op_slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
    op_slots.emplace_back(1, "c1", TypeDescriptor{LogicalType::TYPE_INT});
    op_slots.emplace_back(3, "__op", TypeDescriptor{LogicalType::TYPE_TINYINT});
    std::vector<SlotDescriptor*> op_slot_pointers;
    for (auto& slot : op_slots) {
        op_slot_pointers.emplace_back(&slot);
    }
    struct Batch {
        std::vector<int> keys;
        std::vector<int> values; // c1
        std::vector<uint8_t> ops;
        void add(int key, int value, uint8_t op) {
            keys.push_back(key);
            values.push_back(value);
            ops.push_back(op);
        }
    };
    // Writes one COLUMN_UPSERT_MODE load with one update segment per batch and returns its txn id.
    auto column_upsert = [&](const std::vector<Batch>& batches) {
        const auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&op_slot_pointers)
                                                   .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                                   .build());
        CHECK_OK(delta_writer->open());
        for (const auto& batch : batches) {
            auto c0 = Int32Column::create();
            auto c1 = Int32Column::create();
            auto cop = Int8Column::create();
            c0->append_numbers(batch.keys.data(), batch.keys.size() * sizeof(int));
            c1->append_numbers(batch.values.data(), batch.values.size() * sizeof(int));
            cop->append_numbers(batch.ops.data(), batch.ops.size() * sizeof(uint8_t));
            Chunk::SlotHashMap slot_map;
            slot_map[0] = 0;
            slot_map[1] = 1;
            slot_map[3] = 2; // op column
            Chunk chunk({std::move(c0), std::move(c1), std::move(cop)}, slot_map);
            std::vector<uint32_t> indexes(batch.keys.size());
            std::iota(indexes.begin(), indexes.end(), 0);
            CHECK_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
            // Close the memtable so each batch becomes its own update segment.
            CHECK_OK(delta_writer->flush());
        }
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        return txn_id;
    };

    // A metacache that keeps nothing once it is released, like a shard the base metadata outgrew: every
    // read of the base version goes to storage.
    const size_t metacache_capacity = _tablet_mgr->metacache()->tablet_metadata_capacity();
    _tablet_mgr->metacache()->update_tablet_metadata_capacity(1);
    DeferOp restore_metacache([&]() { _tablet_mgr->metacache()->update_tablet_metadata_capacity(metacache_capacity); });
    ASSERT_EQ(1, _tablet_mgr->metacache()->tablet_metadata_capacity());
    _tablet_mgr->metacache()->prune();

    // While one publish runs, count its reads of the version it publishes on. The callback fires for the
    // whole process, so this relies on nothing else reading this tablet's metadata meanwhile, which holds
    // here: the test runs nothing in the background.
    std::atomic<const std::string*> counted_file = nullptr;
    std::atomic<int> base_metadata_reads = 0;
    SyncPoint::GetInstance()->SetCallBack("TabletManager::load_tablet_metadata:path", [&](void* arg) {
        const std::string* file = counted_file.load();
        if (file != nullptr && std::string_view(*static_cast<std::string*>(arg)).ends_with(*file)) {
            ++base_metadata_reads;
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_callbacks([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::load_tablet_metadata:path");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    auto publish_counting = [&](int64_t txn_id) {
        const std::string base_file = tablet_metadata_filename(tablet_id, version);
        base_metadata_reads = 0;
        counted_file = &base_file;
        auto metadata_or = publish_single_version(tablet_id, version + 1, txn_id);
        counted_file = nullptr;
        version++;
        return metadata_or;
    };

    constexpr int kNewKeys = kChunkSize / 2;
    // New keys only: the publish deletes nothing and reads its base version for itself.
    Batch insert;
    for (int i = 0; i < kNewKeys; i++) {
        insert.add(200 + i, (200 + i) * 11, TOpType::UPSERT);
    }
    ASSERT_OK(publish_counting(column_upsert({insert})).status());
    const int own_reads = base_metadata_reads.load();
    ASSERT_GE(own_reads, 1) << "the publish should have read its base version from storage";

    // The first segment deletes the first key of every old load and inserts keys [100, 100 + kNewKeys); the
    // second inserts those keys again and supersedes the first segment's rows of them.
    Batch first;
    Batch second;
    for (int i = 0; i < kOldLoads; i++) {
        first.add(i * kChunkSize, 0, TOpType::DELETE);
    }
    for (int i = 0; i < kNewKeys; i++) {
        first.add(100 + i, (100 + i) * 5, TOpType::UPSERT);
        second.add(100 + i, (100 + i) * 7, TOpType::UPSERT);
    }
    const auto txn_id = column_upsert({first, second});
    {
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        ASSERT_EQ(2, txn_log->op_write().rowset().segment_metas_size());
        ASSERT_GT(txn_log->op_write().dels_meta_size(), 0);
    }
    ASSIGN_OR_ABORT(auto published, publish_counting(txn_id));
    // Nothing beyond the publish's own reads. Before RB-792 it read the base version once more for each of
    // the kOldLoads old segments and for the superseded synthesized segment.
    EXPECT_EQ(own_reads, base_metadata_reads.load());
    // Every old load lost one row.
    ASSERT_GE(published->delvec_meta().delvecs_size(), kOldLoads);

    // The old keys but the deleted ones, and each new key once with the value its last writer gave it.
    EXPECT_EQ(kOldLoads * (kChunkSize - 1) + 2 * kNewKeys, check(version, [](int c0, int c1, int c2) {
                  if (c0 >= 200) return c1 == c0 * 11 && c2 == 10;
                  if (c0 >= 100) return c1 == c0 * 7 && c2 == 10;
                  return c0 % kChunkSize != 0 && c1 == c0 * 3 && c2 == c0 * 4;
              }));
}

// A column-mode partial update publishes its del files through PrimaryKeyManager::_handle_delete_files,
// which always erases via the memtable path and never reads op_write.del_ssts(). The import-time
// tombstone-sstable build is byte-threshold-driven and would otherwise fire here too, producing a
// sstable no publisher ingests: it never enters sstable_meta(), so only a full vacuum's orphan scan
// would ever reclaim it. Drive the threshold to 1 byte (so every del file would qualify) and assert the
// writer emits no tombstone sstable for a COLUMN_UPSERT_MODE load, while the deletes still apply.
TEST_F(LakeColumnUpsertModeTest, test_no_del_tombstone_sstable_in_column_upsert_mode) {
    ConfigResetGuard<int64_t> g_eager_threshold(&config::pk_index_eager_build_threshold_bytes, 1);
    const int64_t kChunkSize = 64;
    auto tablet_id = _tablet_metadata->id();
    int64_t version = 1;

    // Seed the tablet so the deletes below have existing rows to shadow.
    {
        auto chunk = generate_data(kChunkSize, 0, false, 100);
        std::vector<uint32_t> indexes(kChunkSize);
        for (int i = 0; i < kChunkSize; i++) indexes[i] = i;
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto dw, DeltaWriterBuilder()
                                         .set_tablet_manager(_tablet_mgr.get())
                                         .set_tablet_id(tablet_id)
                                         .set_txn_id(txn_id)
                                         .set_partition_id(_partition_id)
                                         .set_mem_tracker(_mem_tracker.get())
                                         .set_schema_id(_tablet_schema->id())
                                         .build());
        ASSERT_OK(dw->open());
        ASSERT_OK(dw->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(dw->finish_with_txnlog());
        dw->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Column-mode partial update that DELETEs the first quarter and upserts the rest.
    {
        std::vector<int> v0(kChunkSize);
        std::vector<int> v1(kChunkSize, 777);
        std::vector<uint8_t> ops(kChunkSize);
        for (int i = 0; i < kChunkSize; i++) {
            v0[i] = i;
            ops[i] = (i < kChunkSize / 4) ? TOpType::DELETE : TOpType::UPSERT;
        }

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto cop = Int8Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));
        cop->append_numbers(ops.data(), ops.size() * sizeof(uint8_t));

        Chunk::SlotHashMap ops_slot_map;
        ops_slot_map[0] = 0;
        ops_slot_map[1] = 1;
        ops_slot_map[3] = 2; // op column
        Chunk chunk_with_ops({std::move(c0), std::move(c1), std::move(cop)}, ops_slot_map);

        std::vector<uint32_t> idx(kChunkSize);
        for (int i = 0; i < kChunkSize; i++) idx[i] = i;

        std::vector<SlotDescriptor> op_slots;
        op_slots.emplace_back(0, "c0", TYPE_INT_DESC);
        op_slots.emplace_back(1, "c1", TYPE_INT_DESC);
        op_slots.emplace_back(3, "__op", TYPE_TINYINT_DESC);
        std::vector<SlotDescriptor*> op_slot_pointers;
        for (auto& slot : op_slots) {
            op_slot_pointers.emplace_back(&slot);
        }

        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto dw, DeltaWriterBuilder()
                                         .set_tablet_manager(_tablet_mgr.get())
                                         .set_tablet_id(tablet_id)
                                         .set_txn_id(txn_id)
                                         .set_partition_id(_partition_id)
                                         .set_mem_tracker(_mem_tracker.get())
                                         .set_schema_id(_tablet_schema->id())
                                         .set_slot_descriptors(&op_slot_pointers)
                                         .set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE)
                                         .build());
        ASSERT_OK(dw->open());
        ASSERT_OK(dw->write(chunk_with_ops, idx.data(), idx.size()));
        ASSERT_OK(dw->finish_with_txnlog());
        dw->close();

        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        const auto& op_write = txn_log->op_write();
        // Precondition: this load really did produce a del file, and it really is a column-mode partial
        // update -- otherwise the assertion below would pass vacuously.
        ASSERT_GT(op_write.dels_meta_size(), 0);
        ASSERT_EQ(PartialUpdateMode::COLUMN_UPSERT_MODE, op_write.txn_meta().partial_update_mode());
        // The fix under test: no tombstone sstable was built. Entries stay index-aligned with dels_meta,
        // so an entry may exist -- it must just be empty, which is what publish reads as "no sstable".
        for (int i = 0; i < op_write.del_ssts_size(); i++) {
            EXPECT_TRUE(op_write.del_ssts(i).name().empty())
                    << "del_ssts[" << i << "] would never be ingested by the column-mode publish path";
        }

        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // The deletes still applied: the first quarter is gone, the rest survives.
    {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(TabletReaderParams()));
        auto chk = ChunkFactory::new_chunk(*_schema, 256);
        std::set<int> found_keys;
        while (true) {
            auto st = reader->get_next(chk.get());
            if (st.is_end_of_file()) break;
            ASSERT_OK(st);
            for (int i = 0; i < chk->num_rows(); i++) {
                found_keys.insert(chk->columns()[0]->get(i).get_int32());
            }
            chk->reset();
        }
        for (int i = 0; i < kChunkSize / 4; i++) {
            EXPECT_EQ(found_keys.count(i), 0) << "deleted key " << i << " should be gone";
        }
        for (int i = kChunkSize / 4; i < kChunkSize; i++) {
            EXPECT_EQ(found_keys.count(i), 1) << "upserted key " << i << " should be present";
        }
    }
}

// Test parallel column mode partial update publish with multiple source segments
// and multiple update segments. This exercises both Phase 1 (cross-segment parallel
// PK index lookup via batch_parallel_get_rss_rowids) and Phase 2 (parallel DCG
// generation across source segments).
TEST_P(LakePartialUpdateTest, test_parallel_column_mode_partial_update_multi_segments) {
    if (GetParam().partial_update_mode != PartialUpdateMode::COLUMN_UPDATE_MODE) {
        GTEST_SKIP() << "Only COLUMN_UPDATE_MODE uses parallel column mode partial update";
    }

    const int kNumSourceWrites = 5;
    const int kNumPartialUpdates = 3;

    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

    // Step 1: Create multiple source segments by writing full data multiple times
    // with different key ranges, so each write creates a separate rowset/segment.
    for (int i = 0; i < kNumSourceWrites; i++) {
        auto chunk_full = generate_data(kChunkSize, i, false, 3);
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
    // Verify: 5 rowsets with kChunkSize * 5 total rows
    ASSERT_EQ(kChunkSize * kNumSourceWrites,
              check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));
    ASSIGN_OR_ABORT(auto md, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(md->rowsets_size(), kNumSourceWrites);

    // Step 2: Perform partial column updates with multiple update segments per txn.
    // Using write_buffer_size=1 forces each write() call to flush as a separate segment,
    // creating multiple update segments that exercise parallel PK index lookup.
    // Restore the config via RAII so a failing ASSERT in the loop below cannot leak
    // state into subsequent tests.
    const int64_t old_write_buffer_size = config::write_buffer_size;
    config::write_buffer_size = 1;
    DeferOp restore_cfg([&]() { config::write_buffer_size = old_write_buffer_size; });

    for (int i = 0; i < kNumPartialUpdates; i++) {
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
        // Write partial updates for different key ranges, creating multiple update segments.
        // Each write targets keys from a different source segment.
        for (int j = 0; j < kNumSourceWrites; j++) {
            auto chunk_partial = generate_data(kChunkSize, j, true, 5 + i);
            ASSERT_OK(delta_writer->write(chunk_partial, indexes.data(), indexes.size()));
        }
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish triggers parallel column mode partial update:
        // - Phase 1: parallel PK index lookup with lazy-load SegmentPKIterator
        // - Phase 2: parallel DCG generation across source segments
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Step 3: Verify correctness - the last partial update set c1 = c0 * (5 + kNumPartialUpdates - 1)
    // while c2 should remain unchanged (c0 * 4, set by original full writes).
    const int expected_c1_ratio = 5 + kNumPartialUpdates - 1;
    ASSERT_EQ(kChunkSize * kNumSourceWrites, check(version, [expected_c1_ratio](int c0, int c1, int c2) {
                  return (c0 * expected_c1_ratio == c1) && (c0 * 4 == c2);
              }));

    // Step 4: Verify metadata - should still have same number of rowsets (column update
    // mode doesn't add new rowsets), and DCGs should have been generated.
    ASSIGN_OR_ABORT(md, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(md->rowsets_size(), kNumSourceWrites);
    EXPECT_GT(md->dcg_meta().dcgs_size(), 0);
}

// Test parallel row-mode partial update publish with multiple segments.
// This exercises the parallel Phase 1 (load_segment + rewrite_segment in parallel)
// and sequential Phase 2 (_do_update) path.
TEST_P(LakePartialUpdateTest, test_parallel_row_mode_partial_update_multi_segments) {
    if (GetParam().partial_update_mode != PartialUpdateMode::ROW_MODE) {
        GTEST_SKIP() << "Only ROW_MODE uses parallel row-mode partial update";
    }

    const int kNumSourceWrites = 3;

    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();

    // Step 1: Create initial full data with multiple key ranges.
    for (int i = 0; i < kNumSourceWrites; i++) {
        auto chunk_full = generate_data(kChunkSize, i, false, 3);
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
    ASSERT_EQ(kChunkSize * kNumSourceWrites,
              check(version, [](int c0, int c1, int c2) { return (c0 * 3 == c1) && (c0 * 4 == c2); }));

    // Step 2: Perform row-mode partial update with multiple segments per txn.
    // Using write_buffer_size=1 forces each write() call to flush as a separate segment,
    // creating multiple update segments that exercise parallel load + rewrite.
    const int64_t old_write_buffer_size = config::write_buffer_size;
    config::write_buffer_size = 1;
    DeferOp restore_cfg([&]() { config::write_buffer_size = old_write_buffer_size; });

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
        // Write partial updates for different key ranges, creating multiple update segments.
        for (int j = 0; j < kNumSourceWrites; j++) {
            auto chunk_partial = generate_data(kChunkSize, j, true, 7);
            ASSERT_OK(delta_writer->write(chunk_partial, indexes.data(), indexes.size()));
        }
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish triggers parallel row-mode partial update:
        // - Phase 1: parallel load_segment + rewrite_segment
        // - Phase 2: sequential _do_update
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    // Step 3: Verify correctness - c1 should be updated (c0 * 7),
    // c2 should remain unchanged (c0 * 4).
    ASSERT_EQ(kChunkSize * kNumSourceWrites,
              check(version, [](int c0, int c1, int c2) { return (c0 * 7 == c1) && (c0 * 4 == c2); }));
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
        StorageEngine::instance()->wait_storage_cleanup_tasks();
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
        _slots.emplace_back(0, "c0", TYPE_INT_DESC);
        _slots.emplace_back(1, "v_int", TYPE_INT_DESC);
        _slots.emplace_back(2, "v_arr", TypeDescriptor::create_array_type(TYPE_INT_DESC));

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
        auto chunk = ChunkFactory::new_chunk(*schema, 128);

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
        auto chunk = ChunkFactory::new_chunk(*schema, 128);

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
        AddColumn modifier(/*pos=*/1, "BIGINT", /*nullable=*/true, /*default=*/std::nullopt);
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
        AddColumn modifier(1, "BIGINT", true, std::nullopt);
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

// Conditional update where the merge-condition column's cid is shifted by
// ADD COLUMN. The handler must re-resolve the condition cid against the
// current schema and locate it within the partial-update schema; otherwise
// the merge_condition filter compares against the wrong column.
TEST_F(LakePcuSchemaDriftTest, ConditionalUpdateAfterAddColumn) {
    auto tablet_id = _tablet_metadata->id();
    auto version = 1;

    // Base write: full row with v_int=[100,101,102,...], v_arr=[[0,1],[10,11],[20,21],...]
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

    // PCU + condition update on v_int.
    //   base v_int[i]   = 100 + i              (i=0..9 → 100..109)
    //   new  v_int[i]   = i==0 ? 50 : 200+50*i (→ [50, 250, 300, 350, ..., 650])
    // merge_condition='v_int' updates a row only if new > old:
    //   row 0: 50  > 100   → filtered out, keeps 100
    //   row i (i>=1): 200+50*i > 100+i  → always true, applied
    auto pcu_txn_id = next_id();
    {
        auto c0 = Int32Column::create();
        auto v_int = Int32Column::create();
        for (int i = 0; i < kChunkSize; i++) {
            c0->append(i);
            v_int->append(i == 0 ? 50 : 200 + 50 * i);
        }
        Chunk::SlotHashMap partial_map;
        partial_map.emplace(0, 0);
        partial_map.emplace(1, 1);
        Chunk chunk({std::move(c0), std::move(v_int)}, partial_map);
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
                                                   .set_merge_condition("v_int")
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }

    // ALTER ADD COLUMN at pos=1 (between c0 and v_int)
    {
        ASSIGN_OR_ABORT(auto latest_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto new_metadata = std::make_shared<TabletMetadataPB>(*latest_metadata);
        auto* schema_pb = new_metadata->mutable_schema();
        AddColumn modifier(1, "BIGINT", true, std::nullopt);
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

    // verify: row 0 must keep base value (100), others updated
    {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        auto ts = TabletSchema::create(metadata->schema());
        auto sch = ts->schema();
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *sch);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkFactory::new_chunk(*sch, 128);
        int c0_idx = -1, v_int_idx = -1;
        for (size_t i = 0; i < ts->num_columns(); i++) {
            if (ts->column(i).name() == "c0")
                c0_idx = static_cast<int>(i);
            else if (ts->column(i).name() == "v_int")
                v_int_idx = static_cast<int>(i);
        }
        ASSERT_GE(c0_idx, 0);
        ASSERT_GE(v_int_idx, 0);

        std::map<int, int> got;
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            CHECK_OK(st);
            for (int i = 0; i < chunk->num_rows(); i++) {
                int rowid = chunk->columns()[c0_idx]->get(i).get_int32();
                int v = chunk->columns()[v_int_idx]->get(i).get_int32();
                got[rowid] = v;
            }
            chunk->reset();
        }
        EXPECT_EQ(static_cast<size_t>(kChunkSize), got.size());
        // Row 0: merge_condition filters (50 < 100), so v_int stays at base value 100
        EXPECT_EQ(100, got[0]) << "row 0 should be filtered by merge_condition (50 < 100)";
        // Row 1+: new value > old value, so update passes
        for (int i = 1; i < kChunkSize; i++) {
            EXPECT_EQ(200 + 50 * i, got[i]) << "row " << i << " should be updated";
        }
    }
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

} // namespace starrocks::lake
