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
#include <unistd.h>

#include <map>
#include <numeric>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <tuple>

#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/schema.h"
#include "column/vectorized_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/logging.h"
#include "common/thread/threadpool.h"
#include "gen_cpp/Types_types.h"
#include "runtime/runtime_env.h"
#include "storage/chunk_helper.h"
#include "storage/datum_variant.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/metacache.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/tablet_reshard.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/test_util.h"
#include "storage/lake/transactions.h"
#include "storage/rowset/segment_options.h"
#include "storage/storage_engine.h"
#include "storage/tablet_schema.h"
#include "storage/types.h"
#include "storage/variant_tuple.h"

namespace starrocks::lake {

class LakeAutoIncrementPartialUpdateTest : public TestBase {
public:
    LakeAutoIncrementPartialUpdateTest() : TestBase(kTestDirectory) {}

    void recreate_schema(int auto_column) {
        _tablet_metadata = std::make_shared<TabletMetadata>();
        _tablet_metadata->set_id(next_id());
        _tablet_metadata->set_version(1);
        _tablet_metadata->set_next_rowset_id(1);
        _slots.clear();
        _slot_pointers.clear();
        _slot_cid_map.clear();
        //
        //  | column | type | KEY | NULL | isAutoIncrement |
        //  +--------+------+-----+------+-----------------+
        //  |   c0   |  INT | YES |  NO  |      FALSE      |
        //  |   c1   |BIGINT| NO  |  NO  |      TRUE       |
        //  |   c2   |  INT | NO  |  NO  |      FALSE      |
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
            c1->set_type("BIGINT");
            c1->set_is_key(false);
            c1->set_is_nullable(false);
            if (auto_column == 1) {
                c1->set_is_auto_increment(true);
            }
            c1->set_aggregation("REPLACE");
        }
        auto c2 = schema->add_column();
        {
            c2->set_unique_id(next_id());
            c2->set_name("c2");
            c2->set_type("BIGINT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            if (auto_column == 2) {
                c1->set_is_auto_increment(true);
            }
            c2->set_aggregation("REPLACE");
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
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void SetUp() override { clear_and_init_test_dir(); }

    void TearDown() override {
        // check primary index cache's ref
        EXPECT_TRUE(_primary_key_mgr->TEST_check_primary_index_cache_ref(_tablet_metadata->id(), 1));
        remove_test_dir_or_die();
    }

    Chunk generate_data(int chunk_size, bool partial, int key_shift = 0) {
        std::vector<int> v0(chunk_size);
        std::vector<int64_t> v1(chunk_size);
        std::vector<int64_t> v2(chunk_size);

        if (partial) {
            v1.assign(chunk_size, 0);
        } else {
            v1.resize(chunk_size);
            std::iota(v1.begin(), v1.end(), 1);
        }

        for (int i = 0; i < chunk_size; i++) {
            v0[i] = i + key_shift;
        }

        auto c0 = Int32Column::create();
        auto c1 = Int64Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int64_t));

        if (!partial) {
            for (int i = 0; i < chunk_size; i++) {
                v2[i] = i;
            }
            auto c2 = Int64Column::create();
            c2->append_numbers(v2.data(), v2.size() * sizeof(int64_t));
            return Chunk({std::move(c0), std::move(c1), std::move(c2)}, _slot_cid_map);
        } else {
            return Chunk({std::move(c0), std::move(c1)}, _slot_cid_map);
        }
    }

    int64_t check(int64_t version, std::function<bool(int c0, int c1, int c2)> check_fn) {
        return check(_tablet_metadata->id(), version, std::move(check_fn));
    }

    int64_t check(int64_t tablet_id, int64_t version, std::function<bool(int c0, int c1, int c2)> check_fn) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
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
                EXPECT_TRUE(
                        check_fn(cols[0]->get(i).get_int32(), cols[1]->get(i).get_int64(), cols[2]->get(i).get_int64()))
                        << "c0=" << cols[0]->get(i).get_int32() << "c1=" << cols[1]->get(i).get_int64()
                        << "c2=" << cols[2]->get(i).get_int64();
            }
            chunk->reset();
        }
        return ret;
    }

    // Upserts (c0, c2) for the keys [0, kChunkSize), leaving the AUTO_INCREMENT column c1 to the writer.
    int64_t write_without_auto_increment_column(int64_t value_offset) {
        auto c0 = Int32Column::create();
        auto c1 = Int64Column::create();
        auto c2 = Int64Column::create();
        for (int i = 0; i < kChunkSize; i++) {
            c0->append(i);
            c1->append(0);
            c2->append(i + value_offset);
        }
        Chunk chunk({std::move(c0), std::move(c1), std::move(c2)}, _slot_cid_map);
        return write(_tablet_mgr.get(), chunk, nullptr, true);
    }

    // Deletes the keys [0, kChunkSize) through |tablet_mgr|.
    int64_t write_delete(TabletManager* tablet_mgr) {
        auto c0 = Int32Column::create();
        auto c1 = Int64Column::create();
        auto c2 = Int64Column::create();
        auto op = Int8Column::create();
        for (int i = 0; i < kChunkSize; i++) {
            c0->append(i);
            c1->append(0);
            c2->append(0);
            op->append(TOpType::DELETE);
        }
        std::vector<SlotDescriptor> slots;
        slots.emplace_back(0, "c0", TYPE_INT_DESC);
        slots.emplace_back(1, "c1", TYPE_BIGINT_DESC);
        slots.emplace_back(2, "c2", TYPE_BIGINT_DESC);
        slots.emplace_back(3, "__op", TYPE_INT_DESC);
        std::vector<SlotDescriptor*> slot_pointers;
        for (auto& slot : slots) {
            slot_pointers.emplace_back(&slot);
        }
        auto slot_cid_map = _slot_cid_map;
        slot_cid_map.emplace(3, 3);
        Chunk chunk({std::move(c0), std::move(c1), std::move(c2), std::move(op)}, slot_cid_map);
        return write(tablet_mgr, chunk, &slot_pointers, false);
    }

    int64_t write(TabletManager* tablet_mgr, const Chunk& chunk, const std::vector<SlotDescriptor*>* slots,
                  bool miss_auto_increment_column) {
        std::vector<uint32_t> indexes(chunk.num_rows());
        std::iota(indexes.begin(), indexes.end(), 0);
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(tablet_mgr)
                                                   .set_tablet_id(_tablet_metadata->id())
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(slots)
                                                   .set_miss_auto_increment_column(miss_auto_increment_column)
                                                   .set_table_id(_table_id)
                                                   .build());
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        return txn_id;
    }

    // Hands out the ids from 1 on, in place of the interval a load asks FE for.
    static void start_auto_increment_ids() {
        SyncPoint::GetInstance()->SetCallBack("StorageEngine::get_next_increment_id_interval.1", [](void* arg) {
            auto& meta = *(std::shared_ptr<AutoIncrementMeta>*)(arg);
            if (meta->max == 0) {
                meta->min = 1;
                meta->max = 1000000;
            }
        });
        SyncPoint::GetInstance()->EnableProcessing();
    }

protected:
    // CI runs the suites of this file in parallel processes, which must not share a directory.
    inline static const std::string kTestDirectory =
            "test_lake_auto_increment_partial_update_" + std::to_string(getpid());
    constexpr static const int kChunkSize = 12;

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = 7561;
    int64_t _table_id = next_id();
    std::vector<SlotDescriptor> _slots;
    std::vector<SlotDescriptor*> _slot_pointers;
    Chunk::SlotHashMap _slot_cid_map;
};

TEST_F(LakeAutoIncrementPartialUpdateTest, test_write) {
    recreate_schema(1);
    auto chunk0 = generate_data(kChunkSize, false);
    auto chunk1 = generate_data(kChunkSize, true);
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
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c1 - 1 == c0) && (c1 - 1 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("StorageEngine::get_next_increment_id_interval.1", [](void* arg) {
        auto& meta = *(std::shared_ptr<AutoIncrementMeta>*)(arg);
        meta->min = 1;
        meta->max = kChunkSize * 2;
    });

    // partial update with normal column and auto increment column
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
                                                   .set_miss_auto_increment_column(true)
                                                   .set_table_id(next_id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        // multi segment
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    config::write_buffer_size = old_size;
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c1 - 1 == c0) && (c1 - 1 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);
    EXPECT_TRUE(_primary_key_mgr->update_state_mem_tracker()->consumption() == 0);

    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->DisableProcessing();
}

TEST_F(LakeAutoIncrementPartialUpdateTest, test_write2) {
    recreate_schema(2);
    auto chunk0 = generate_data(kChunkSize, false);
    auto chunk1 = generate_data(kChunkSize, true);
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
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c1 - 1 == c0) && (c1 - 1 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("StorageEngine::get_next_increment_id_interval.1", [](void* arg) {
        auto& meta = *(std::shared_ptr<AutoIncrementMeta>*)(arg);
        meta->min = 1;
        meta->max = kChunkSize * 2;
    });

    // partial update with auto increment column only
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
                                                   .set_miss_auto_increment_column(true)
                                                   .set_table_id(next_id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        // multi segment
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    config::write_buffer_size = old_size;
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c1 - 1 == c0) && (c1 - 1 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);

    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->DisableProcessing();
}

TEST_F(LakeAutoIncrementPartialUpdateTest, test_resolve_conflict) {
    recreate_schema(1);
    auto chunk0 = generate_data(kChunkSize, false);
    auto chunk1 = generate_data(kChunkSize, true);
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
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c1 - 1 == c0) && (c1 - 1 == c2); }));
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 3);

    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("StorageEngine::get_next_increment_id_interval.1", [](void* arg) {
        auto& meta = *(std::shared_ptr<AutoIncrementMeta>*)(arg);
        meta->min = 1;
        meta->max = kChunkSize * 2;
    });

    // concurrent partial update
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
                                                   .set_miss_auto_increment_column(true)
                                                   .set_table_id(next_id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }
    // publish in order
    for (auto txn_id : txn_ids) {
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, check(version, [](int c0, int c1, int c2) { return (c1 - 1 == c0) && (c1 - 1 == c2); }));
    ASSIGN_OR_ABORT(new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    EXPECT_EQ(new_tablet_metadata->rowsets_size(), 6);

    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->DisableProcessing();
}

// The keys are deleted by a publish on another CN, which this CN does not see: its latest cached metadata and its
// loaded index stay at the version before the delete. A load that starts after the delete is visible and writes the
// same keys through this CN used to look them up there, take them for existing rows and write the id 0 for them;
// publish then found neither an old row nor an id, and dropped the rows of a load that had succeeded.
TEST_F(LakeAutoIncrementPartialUpdateTest, test_reinsert_after_delete_published_on_other_cn) {
    recreate_schema(1);
    start_auto_increment_ids();
    const auto tablet_id = _tablet_metadata->id();
    ASSERT_OK(publish_single_version(tablet_id, 2, write_without_auto_increment_column(100)).status());
    ASSERT_EQ(kChunkSize, check(2, [](int c0, int c1, int c2) { return c1 == c0 + 1 && c2 == c0 + 100; }));

    {
        PrimaryKeyManager other_primary_key_mgr(_lp, _mem_tracker.get());
        TabletManager other_tablet_mgr(_lp, &other_primary_key_mgr, 1024 * 1024, 1024 * 1024,
                                       PlatformEnv::GetInstance()->store_path_registry());
        auto txn_id = write_delete(&other_tablet_mgr);
        ASSERT_OK(TEST_publish_single_version(&other_tablet_mgr, tablet_id, 3, txn_id).status());
    }
    ASSERT_EQ(0, check(3, [](int c0, int c1, int c2) { return false; }));
    ASSERT_EQ(2, _tablet_mgr->get_latest_cached_tablet_metadata(tablet_id)->version());

    ASSERT_OK(publish_single_version(tablet_id, 4, write_without_auto_increment_column(200)).status());
    // New rows, so with new ids.
    ASSERT_EQ(kChunkSize, check(4, [](int c0, int c1, int c2) { return c1 > kChunkSize && c2 == c0 + 200; }));
}

// The same keys are deleted between the write of a load and its publish. Published after the delete, the load inserts
// them as new rows.
TEST_F(LakeAutoIncrementPartialUpdateTest, test_delete_published_between_write_and_publish) {
    recreate_schema(1);
    start_auto_increment_ids();
    const auto tablet_id = _tablet_metadata->id();
    ASSERT_OK(publish_single_version(tablet_id, 2, write_without_auto_increment_column(100)).status());

    auto upsert_txn_id = write_without_auto_increment_column(200);
    ASSERT_OK(publish_single_version(tablet_id, 3, write_delete(_tablet_mgr.get())).status());
    ASSERT_EQ(0, check(3, [](int c0, int c1, int c2) { return false; }));
    ASSERT_OK(publish_single_version(tablet_id, 4, upsert_txn_id).status());
    ASSERT_EQ(kChunkSize, check(4, [](int c0, int c1, int c2) { return c1 > kChunkSize && c2 == c0 + 200; }));

    // An upsert of rows that exist keeps their ids.
    std::map<int, int> ids;
    check(4, [&](int c0, int c1, int c2) { return ids.emplace(c0, c1).second; });
    ASSERT_OK(publish_single_version(tablet_id, 5, write_without_auto_increment_column(300)).status());
    ASSERT_EQ(kChunkSize, check(5, [&](int c0, int c1, int c2) { return c1 == ids[c0] && c2 == c0 + 300; }));
}

// Publish reads base segments through the segment metacache, but the auto-increment branch reads this
// transaction's own partial segment through a schema restricted to the partial-update columns. Such a
// Segment must never reach the cache: it has no column reader for the columns the schema leaves out,
// and a later reader that hit it would silently get their default values instead of the stored data.
TEST_F(LakeAutoIncrementPartialUpdateTest, test_partial_segment_stays_out_of_metacache) {
    recreate_schema(1);
    auto chunk0 = generate_data(kChunkSize, false);
    // Shifting the keys leaves half of them absent from the base rowset. Those new rows are what makes
    // publish read the auto-increment column out of the transaction's own segment.
    auto chunk1 = generate_data(kChunkSize, true, kChunkSize / 2);
    std::vector<uint32_t> indexes(kChunkSize);
    std::iota(indexes.begin(), indexes.end(), 0);

    int64_t version = 1;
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
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, ++version, txn_id).status());
    }

    ASSIGN_OR_ABORT(auto base_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_EQ(1, base_metadata->rowsets_size());
    ASSERT_EQ(1, base_metadata->rowsets(0).segment_metas_size());
    const auto base_segment_key =
            _tablet_mgr->segment_location(tablet_id, base_metadata->rowsets(0).segment_metas(0).filename());

    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_sync_point([]() {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("StorageEngine::get_next_increment_id_interval.1", [](void* arg) {
        auto& meta = *(std::shared_ptr<AutoIncrementMeta>*)(arg);
        meta->min = 1;
        meta->max = kChunkSize * 2;
    });

    const auto txn_id = next_id();
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(tablet_id)
                                               .set_txn_id(txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_slot_descriptors(&_slot_pointers)
                                               .set_miss_auto_increment_column(true)
                                               .set_table_id(next_id())
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
    ASSERT_GT(txn_log->op_write().rowset().segment_metas_size(), 0);
    std::vector<std::string> partial_segment_keys;
    for (const auto& segment_meta : txn_log->op_write().rowset().segment_metas()) {
        partial_segment_keys.emplace_back(_tablet_mgr->segment_location(tablet_id, segment_meta.filename()));
    }

    _tablet_mgr->prune_metacache();
    ASSERT_OK(publish_single_version(tablet_id, ++version, txn_id).status());

    // The base segment read is the one that benefits from the cache, and it is in there.
    EXPECT_NE(nullptr, _tablet_mgr->metacache()->lookup_segment(MetacacheKey::TEST_from_string(base_segment_key)));
    // The transaction's own partial segment is not.
    for (const auto& key : partial_segment_keys) {
        EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_segment(MetacacheKey::TEST_from_string(key))) << key;
    }

    // Half the keys are new, so the tablet ends up with 1.5 chunks worth of rows.
    EXPECT_EQ(kChunkSize + kChunkSize / 2, check(version, [](int c0, int c1, int c2) { return c1 > 0; }));
}

// A SPLIT child is handed its siblings' rows too, and its index can still resolve their keys to a rowset the split
// pruned away. Publish must not look those locations up, and it did when all of the following held: the table is
// ordered by a separate sort key (so the segment is read whole and the siblings' rows are masked, not skipped), the
// load omits the AUTO_INCREMENT column, and it is published in a batch.
TEST_F(LakeAutoIncrementPartialUpdateTest, test_batch_cross_publish_ignores_pruned_sibling_rows) {
    constexpr int kOwnedLower = 3;
    constexpr int kOwnedUpper = 9;
    constexpr int kOwnedRows = kOwnedUpper - kOwnedLower;

    recreate_schema(1);
    // This tablet owns the keys [kOwnedLower, kOwnedUpper), and its segments are ordered by c2.
    auto* schema_pb = _tablet_metadata->mutable_schema();
    schema_pb->set_id(next_id());
    schema_pb->set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
    schema_pb->add_sort_key_idxes(2);
    schema_pb->add_sort_key_unique_ids(schema_pb->column(2).unique_id());
    auto set_bound = [](auto* bound, int value) {
        VariantTuple tuple;
        tuple.append(DatumVariant(get_type_info(LogicalType::TYPE_INT), Datum(value)));
        tuple.to_proto(bound);
    };
    auto* range_pb = _tablet_metadata->mutable_range();
    set_bound(range_pb->mutable_lower_bound(), kOwnedLower);
    range_pb->set_lower_bound_included(true);
    set_bound(range_pb->mutable_upper_bound(), kOwnedUpper);
    range_pb->set_upper_bound_included(false);
    _tablet_schema = TabletSchema::create(*schema_pb);
    ASSERT_TRUE(_tablet_schema->has_separate_primary_sort_key());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    ASSERT_OK(_tablet_mgr->create_schema_file(_tablet_metadata->id(), _tablet_metadata->schema()));

    start_auto_increment_ids();
    DeferOp clear_sync_point([]() {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });
    const auto tablet_id = _tablet_metadata->id();

    // What convert_txn_log_for_splitting leaves behind.
    auto write_shared = [&](int64_t value_offset) {
        auto txn_id = write_without_auto_increment_column(value_offset);
        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        auto shared_log = std::make_shared<TxnLog>(*txn_log);
        auto* rowset = shared_log->mutable_op_write()->mutable_rowset();
        rowset->mutable_range()->CopyFrom(_tablet_metadata->range());
        for (auto& segment_meta : *rowset->mutable_segment_metas()) {
            segment_meta.set_shared(true);
        }
        CHECK_OK(_tablet_mgr->put_txn_log(shared_log));
        return txn_id;
    };

    // v2 indexes every key, the siblings' included. v3 moves the owned keys to a rowset of their own.
    ASSERT_OK(publish_single_version(tablet_id, 2, write_without_auto_increment_column(100)).status());
    std::map<int, int> ids;
    ASSERT_EQ(kChunkSize, check(2, [&](int c0, int c1, int c2) { return ids.emplace(c0, c1).second; }));
    ASSERT_OK(publish_single_version(tablet_id, 3, write_shared(200)).status());

    // The first rowset now holds live rows of the siblings only. Prune it as a split does; the index still has their
    // keys.
    {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, 3));
        ASSERT_EQ(2, metadata->rowsets_size());
        ASSERT_EQ(kOwnedRows, metadata->rowsets(0).num_dels());
        auto pruned = std::make_shared<TabletMetadata>(*metadata);
        pruned->mutable_rowsets()->DeleteSubrange(0, 1);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(pruned));
    }
    ASSERT_EQ(kOwnedRows, check(3, [&](int c0, int c1, int c2) { return c1 == ids[c0] && c2 == c0 + 200; }));

    std::vector<int64_t> txn_ids{write_shared(300), write_shared(400)};
    ASSERT_OK(batch_publish(tablet_id, 3, 5, txn_ids).status());
    ASSERT_EQ(kOwnedRows, check(5, [&](int c0, int c1, int c2) {
                  return c0 >= kOwnedLower && c0 < kOwnedUpper && c1 == ids[c0] && c2 == c0 + 400;
              }));
}

<<<<<<< HEAD
=======
// A partial update without the auto increment column finds all its keys in the tablet. A delete of key 0 is published
// before it. The writer gave each row a new auto increment value, so the publish of the partial update inserts key 0
// again, with its new value: one insert change. The update of each other key keeps the value of its row, and is one
// delete change and one insert change.
TEST_F(LakeAutoIncrementPartialUpdateTest, test_cdc_stats_with_concurrent_delete) {
    recreate_schema(1);
    _tablet_metadata->mutable_cdc_metadata()->set_enable_cdc(true);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    const int64_t tablet_id = _tablet_metadata->id();
    start_auto_increment_ids();
    DeferOp clear_sync_point([]() {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });
    auto write_txn = [&](const Chunk& chunk, const std::vector<SlotDescriptor*>& slots,
                         bool miss_auto_increment_column) {
        std::vector<uint32_t> indexes(chunk.num_rows());
        std::iota(indexes.begin(), indexes.end(), 0);
        const int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, DeltaWriterBuilder()
                                             .set_tablet_manager(_tablet_mgr.get())
                                             .set_tablet_id(tablet_id)
                                             .set_txn_id(txn_id)
                                             .set_partition_id(_partition_id)
                                             .set_mem_tracker(_mem_tracker.get())
                                             .set_schema_id(_tablet_schema->id())
                                             .set_slot_descriptors(&slots)
                                             .set_miss_auto_increment_column(miss_auto_increment_column)
                                             .set_table_id(_table_id)
                                             .build());
        CHECK_OK(writer->open());
        CHECK_OK(writer->write(chunk, indexes.data(), indexes.size()));
        CHECK_OK(writer->finish_with_txnlog());
        writer->close();
        return txn_id;
    };
    SlotDescriptor c2_slot(2, "c2", TYPE_BIGINT_DESC);
    SlotDescriptor op_slot(3, "__op", TYPE_TINYINT_DESC);
    const std::vector<SlotDescriptor*> all_slots{_slot_pointers[0], _slot_pointers[1], &c2_slot, &op_slot};
    // Whole rows of the first |num_keys| keys, each with |op|.
    auto rows_chunk = [&](int num_keys, TOpType::type op) {
        Chunk chunk = generate_data(num_keys, /*partial=*/false);
        auto ops = Int8Column::create();
        for (int i = 0; i < num_keys; i++) {
            ops->append(op);
        }
        chunk.append_column(std::move(ops), op_slot.id());
        return chunk;
    };
    const Chunk all_rows = rows_chunk(kChunkSize, TOpType::UPSERT);
    const Chunk partial_rows = generate_data(kChunkSize, /*partial=*/true);
    const Chunk first_row = rows_chunk(1, TOpType::DELETE);

    // The writer gives key k the auto increment value k + 1, the value it has in |all_rows|.
    const int64_t upsert_txn_id = write_txn(all_rows, all_slots, /*miss_auto_increment_column=*/true);
    ASSERT_OK(publish_single_version(tablet_id, 2, upsert_txn_id).status());
    const int64_t update_txn_id = write_txn(partial_rows, _slot_pointers, /*miss_auto_increment_column=*/true);
    const int64_t delete_txn_id = write_txn(first_row, all_slots, /*miss_auto_increment_column=*/false);
    ASSERT_OK(publish_single_version(tablet_id, 3, delete_txn_id).status());
    ASSERT_OK(publish_single_version(tablet_id, 4, update_txn_id).status());
    // The new row of key 0 has a value that no row had before, and the default of c2.
    EXPECT_EQ(kChunkSize, check(4, [](int c0, int c1, int c2) {
                  return c0 == 0 ? c1 > kChunkSize && c2 == 0 : c1 - 1 == c0 && c2 == c0;
              }));
    expect_cdc_stats(_tablet_mgr.get(), tablet_id, 4,
                     {.base_version = 3, .insert_changes = kChunkSize, .delete_changes = kChunkSize - 1});
}

// Loads with an __op column that leave out the AUTO_INCREMENT column. The parameters are whether the load has c2 (only
// then it goes through the load spill), and how many segments publish prepares at a time.
class LakeAutoIncrementWithDeletesTest : public LakeAutoIncrementPartialUpdateTest,
                                         public testing::WithParamInterface<std::tuple<bool, int>> {
public:
    void SetUp() override {
        LakeAutoIncrementPartialUpdateTest::SetUp();
        recreate_schema(1);

        // Merge every spilled memtable into a segment of its own.
        _old_merge_bytes = config::load_spill_max_merge_bytes;
        config::load_spill_max_merge_bytes = 1;
        auto* pool = RuntimeEnv::GetInstance()->lake_partial_update_thread_pool();
        _old_batch_size = pool->max_threads();
        ASSERT_OK(pool->update_max_threads(batch_size()));

        // There is no FE to ask for ids.
        SyncPoint::GetInstance()->EnableProcessing();
        SyncPoint::GetInstance()->SetCallBack("StorageEngine::get_next_increment_id_interval.1", [this](void* arg) {
            if (_ids == nullptr) {
                _ids = *static_cast<std::shared_ptr<AutoIncrementMeta>*>(arg);
                _ids->min = kFirstNewId;
                _ids->max = kFirstNewId + 1000;
            }
        });
    }

    void TearDown() override {
        SyncPoint::GetInstance()->ClearCallBack("StorageEngine::get_next_increment_id_interval.1");
        SyncPoint::GetInstance()->DisableProcessing();
        EXPECT_OK(RuntimeEnv::GetInstance()->lake_partial_update_thread_pool()->update_max_threads(_old_batch_size));
        config::load_spill_max_merge_bytes = _old_merge_bytes;
        LakeAutoIncrementPartialUpdateTest::TearDown();
    }

protected:
    struct RowOp {
        int key;
        int64_t c2;
        TOpType::type op;
    };

    struct Row {
        int64_t c1;
        int64_t c2;
        bool operator==(const Row&) const = default;
    };

    static bool has_c2() { return std::get<0>(GetParam()); }
    static int batch_size() { return std::get<1>(GetParam()); }

    static RowOp upsert(int key, int64_t c2) { return {key, c2, TOpType::UPSERT}; }
    static RowOp erase(int key) { return {key, 0, TOpType::DELETE}; }

    // The id that load_every_column() gives to a key.
    static int64_t old_id(int key) { return 100 + key; }

    void load_every_column(const std::vector<RowOp>& rows) { load(true, true, {rows}); }

    void load_without_id(const std::vector<std::vector<RowOp>>& memtables) { load(false, has_c2(), memtables); }

    std::unique_ptr<DeltaWriter> open_writer(bool with_c1, bool with_c2) {
        _slot_descs.clear();
        _slot_descs.emplace_back(0, "c0", TYPE_INT_DESC);
        _slot_descs.emplace_back(1, "c1", TYPE_BIGINT_DESC);
        if (with_c2) {
            _slot_descs.emplace_back(2, "c2", TYPE_BIGINT_DESC);
        }
        _slot_descs.emplace_back(_slot_descs.size(), "__op", TYPE_TINYINT_DESC);
        _slots.clear();
        for (auto& slot : _slot_descs) {
            _slots.emplace_back(&slot);
        }

        auto delta_writer = DeltaWriterBuilder()
                                    .set_tablet_manager(_tablet_mgr.get())
                                    .set_tablet_id(_tablet_metadata->id())
                                    .set_txn_id(next_id())
                                    .set_partition_id(_partition_id)
                                    .set_mem_tracker(_mem_tracker.get())
                                    .set_schema_id(_tablet_schema->id())
                                    .set_slot_descriptors(&_slots)
                                    .set_miss_auto_increment_column(!with_c1)
                                    .set_table_id(_table_id)
                                    .build();
        CHECK_OK(delta_writer.status());
        CHECK_OK(delta_writer.value()->open());
        return std::move(delta_writer).value();
    }

    Status write(DeltaWriter* delta_writer, bool with_c1, bool with_c2, const std::vector<RowOp>& rows) {
        auto c0 = Int32Column::create();
        auto c1 = Int64Column::create();
        auto c2 = Int64Column::create();
        auto op = Int8Column::create();
        for (const auto& row : rows) {
            c0->append(row.key);
            c1->append(with_c1 ? old_id(row.key) : int64_t{0});
            c2->append(row.c2);
            op->append(static_cast<int8_t>(row.op));
        }
        Columns columns;
        columns.emplace_back(std::move(c0));
        columns.emplace_back(std::move(c1));
        if (with_c2) {
            columns.emplace_back(std::move(c2));
        }
        columns.emplace_back(std::move(op));
        Chunk::SlotHashMap slot_id_to_index;
        for (size_t i = 0; i < _slots.size(); i++) {
            slot_id_to_index.emplace(_slots[i]->id(), i);
        }
        Chunk chunk(std::move(columns), slot_id_to_index);
        std::vector<uint32_t> indexes(rows.size());
        std::iota(indexes.begin(), indexes.end(), 0);
        return delta_writer->write(chunk, indexes.data(), indexes.size());
    }

    // Write `memtables`, each flushed on its own, in a transaction that is not published yet. Returns its id.
    StatusOr<int64_t> write_txn(bool with_c1, bool with_c2, const std::vector<std::vector<RowOp>>& memtables) {
        auto delta_writer = open_writer(with_c1, with_c2);
        for (const auto& rows : memtables) {
            RETURN_IF_ERROR(write(delta_writer.get(), with_c1, with_c2, rows));
            RETURN_IF_ERROR(delta_writer->manual_flush());
        }
        RETURN_IF_ERROR(delta_writer->finish_with_txnlog());
        const int64_t txn_id = delta_writer->txn_id();
        delta_writer->close();
        return txn_id;
    }

    // Load `memtables`, each flushed on its own, as the next version of the tablet.
    void load(bool with_c1, bool with_c2, const std::vector<std::vector<RowOp>>& memtables) {
        ASSIGN_OR_ABORT(const int64_t txn_id, write_txn(with_c1, with_c2, memtables));
        ASSERT_OK(publish_single_version(_tablet_metadata->id(), ++_version, txn_id).status());

        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), _version));
        ASSERT_EQ(memtables.size(), metadata->rowsets(metadata->rowsets_size() - 1).segment_metas_size());
    }

    std::map<int, Row> read_rows() { return read_rows(_tablet_metadata->id(), _version); }

    std::map<int, Row> read_rows(int64_t tablet_id, int64_t version) {
        std::map<int, Row> rows;
        // check() reports a key that is visible twice.
        check(tablet_id, version, [&rows](int c0, int c1, int c2) { return rows.emplace(c0, Row{c1, c2}).second; });
        return rows;
    }

    static constexpr int64_t kFirstNewId = 1000;

    int64_t _version = 1;
    std::shared_ptr<AutoIncrementMeta> _ids;
    std::vector<SlotDescriptor> _slot_descs;
    std::vector<SlotDescriptor*> _slots;
    int64_t _old_merge_bytes = 0;
    int _old_batch_size = 0;
};

// A load deletes keys and writes them again in later memtables.
TEST_P(LakeAutoIncrementWithDeletesTest, test_write_deleted_keys_again) {
    ASSERT_NO_FATAL_FAILURE(load_every_column({upsert(0, 0), upsert(1, 1), upsert(2, 2), upsert(3, 3), upsert(4, 4),
                                               upsert(5, 5), upsert(6, 6), upsert(7, 7)}));
    ASSERT_NO_FATAL_FAILURE(load_without_id({
            {erase(0), erase(1), erase(2), erase(3), upsert(6, 16)},
            // Key 8 is new.
            {upsert(0, 10), upsert(2, 12), upsert(3, 13), upsert(4, 14), upsert(8, 18)},
            {erase(2), erase(3), upsert(5, 15)},
            {upsert(1, 21), upsert(2, 22)},
    }));
    auto rows = read_rows();

    // The last operation on a key wins, wherever it is in the load.
    const std::map<int, int64_t> expected_c2 = {{0, 10}, {1, 21}, {2, 22}, {4, 14}, {5, 15}, {6, 16}, {7, 7}, {8, 18}};
    std::set<int64_t> ids;
    ASSERT_EQ(expected_c2.size(), rows.size());
    for (const auto& [key, c2] : expected_c2) {
        ASSERT_EQ(1, rows.count(key)) << "key " << key << " is lost";
        ids.emplace(rows[key].c1);
        if (has_c2()) {
            EXPECT_EQ(c2, rows[key].c2) << "key " << key;
        }
    }
    EXPECT_EQ(rows.size(), ids.size()) << "two rows have the same id";
    EXPECT_EQ(0, ids.count(0));

    // A key that the load deleted before it wrote the row is a new row. But publish looks up the rows of a batch before
    // it applies the deletes of that batch. With two segments in a batch, that concerns keys 0 and 2, and what they get
    // is not what this test is about.
    for (int key : batch_size() == 1 ? std::vector<int>{0, 1, 2, 8} : std::vector<int>{1, 8}) {
        EXPECT_GE(rows[key].c1, kFirstNewId) << "key " << key;
        if (!has_c2()) {
            EXPECT_EQ(0, rows[key].c2) << "key " << key;
        }
    }
    // The rows of the other keys keep what the load leaves out.
    for (int key : {4, 5, 6, 7}) {
        EXPECT_EQ(old_id(key), rows[key].c1);
        if (!has_c2()) {
            EXPECT_EQ(key, rows[key].c2);
        }
    }
}

// Nobody waits for a manual flush. When one fails, the rows of its memtable are gone, and the load has to fail later.
TEST_P(LakeAutoIncrementWithDeletesTest, test_failed_manual_flush) {
    ASSERT_NO_FATAL_FAILURE(load_every_column({upsert(0, 0), upsert(1, 1)}));
    auto delta_writer = open_writer(false, has_c2());
    ASSERT_OK(write(delta_writer.get(), false, has_c2(), {upsert(2, 12)}));
    ASSERT_OK(delta_writer->manual_flush());
    ASSERT_NE(nullptr, _ids);

    // Every row needs an id, that of a key that exists too. No id is left, and there is no FE to ask for more.
    const int64_t max_id = _ids->max;
    _ids->max = _ids->min;
    ASSERT_OK(write(delta_writer.get(), false, has_c2(), {upsert(1, 11)}));
    const auto flush_st = delta_writer->manual_flush();
    ASSERT_FALSE(flush_st.ok());

    // There are ids again, but the row of key 1 is gone.
    _ids->max = max_id;
    EXPECT_EQ(flush_st.to_string(false), write(delta_writer.get(), false, has_c2(), {upsert(3, 13)}).to_string(false));
    EXPECT_EQ(flush_st.to_string(false), delta_writer->finish_with_txnlog().status().to_string(false));
    delta_writer->close();
}

// The tablet is split after a load was written and before it is published. Each child gets the whole load and publishes
// its own rows. In the right child they are not the first rows of a segment, and publish has to find their ids there.
TEST_P(LakeAutoIncrementWithDeletesTest, test_publish_after_tablet_split) {
    // Range distribution needs a key encoding that keeps the order of the keys.
    auto* schema = _tablet_metadata->mutable_schema();
    schema->set_id(next_id());
    schema->set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    ASSERT_OK(_tablet_mgr->create_schema_file(_tablet_metadata->id(), *schema));
    _tablet_schema = TabletSchema::create(*schema);
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

    // The left child has the keys below 10, the right one the others.
    auto set_bound = [](TuplePB* bound, int key) {
        VariantTuple tuple;
        tuple.append(DatumVariant(get_type_info(LogicalType::TYPE_INT), Datum(key)));
        tuple.to_proto(bound);
    };
    std::vector<int64_t> children;
    for (const auto& [lower, upper] : std::vector<std::pair<int, int>>{{0, 10}, {10, 100}}) {
        auto child = std::make_shared<TabletMetadata>(*_tablet_metadata);
        child->set_id(next_id());
        set_bound(child->mutable_range()->mutable_lower_bound(), lower);
        child->mutable_range()->set_lower_bound_included(true);
        set_bound(child->mutable_range()->mutable_upper_bound(), upper);
        child->mutable_range()->set_upper_bound_included(false);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(*child));
        children.emplace_back(child->id());
    }
    auto publish_on_children = [&](int64_t version, int64_t txn_id) {
        const std::vector<TxnInfoPB> txns = {TEST_txn_info(txn_id, time(nullptr))};
        for (int i = 0; i < 2; i++) {
            PublishTabletInfo info(PublishTabletInfo::SPLITTING_TABLET, _tablet_metadata->id(), children[i],
                                   /*split_count=*/2, /*split_index=*/i);
            auto res = publish_version(_tablet_mgr.get(), info, version - 1, version, txns, false, std::nullopt);
            ASSERT_OK(res.status());
        }
    };

    const std::vector<RowOp> base_rows = {upsert(1, 1), upsert(2, 2), upsert(11, 11), upsert(12, 12), upsert(14, 14)};
    ASSIGN_OR_ABORT(const int64_t base_txn_id, write_txn(true, true, {base_rows}));
    ASSERT_NO_FATAL_FAILURE(publish_on_children(2, base_txn_id));
    ASSERT_OK(publish_single_version(_tablet_metadata->id(), 2, base_txn_id).status());

    // Key 15 is new.
    ASSIGN_OR_ABORT(const int64_t txn_id,
                    write_txn(false, has_c2(),
                              {{erase(1), erase(11), upsert(2, 22), upsert(14, 24), upsert(15, 25)},
                               {upsert(1, 31), upsert(11, 41), upsert(12, 42)}}));
    ASSERT_NO_FATAL_FAILURE(publish_on_children(3, txn_id));
    ASSERT_OK(publish_single_version(_tablet_metadata->id(), 3, txn_id).status());

    // Every key has its own id, and key 12 its old one.
    auto rows = read_rows(_tablet_metadata->id(), 3);
    ASSERT_EQ(6, rows.size());
    EXPECT_EQ(old_id(12), rows[12].c1);
    std::set<int64_t> ids;
    for (const auto& [key, row] : rows) {
        EXPECT_TRUE(ids.emplace(row.c1).second) << "key " << key << " has the id of another key";
    }
    // Each child has the rows that the tablet has in its range when it is not split.
    using Rows = std::map<int, Row>;
    const auto first_of_right = rows.lower_bound(10);
    EXPECT_EQ(Rows(rows.begin(), first_of_right), read_rows(children[0], 3));
    EXPECT_EQ(Rows(first_of_right, rows.end()), read_rows(children[1], 3));
}

INSTANTIATE_TEST_SUITE_P(LakeAutoIncrementWithDeletesTest, LakeAutoIncrementWithDeletesTest,
                         testing::Combine(testing::Bool(), testing::Values(1, 2)),
                         [](const testing::TestParamInfo<std::tuple<bool, int>>& info) {
                             return std::string(std::get<0>(info.param) ? "with_c2" : "without_c2") + "_batch_" +
                                    std::to_string(std::get<1>(info.param));
                         });

>>>>>>> a6361fe0b7c ([BugFix][RB-2876] Fix BE crashes and lost data when a partial update with deletes flushes several memtables into one tablet (#75189))
// A load that leaves out the AUTO_INCREMENT column writes a candidate id for each of its rows, and publish picks: a new
// row takes its candidate, a row whose key exists keeps the id it has. When the load was written before a tablet split
// and is published after it, every child reads its own slice of the segment, so a row's position in the slice is not its
// position in the file the candidates are read from.
class LakeAutoIncrementCrossPublishTest : public LakeAutoIncrementPartialUpdateTest {
public:
    void SetUp() override {
        LakeAutoIncrementPartialUpdateTest::SetUp();
        recreate_schema(1);
        // Range distribution requires the order-preserving key encoding.
        _tablet_metadata->mutable_schema()->set_id(next_id());
        _tablet_metadata->mutable_schema()->set_primary_key_encoding_type(
                PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
        put_tablet(*_tablet_metadata);
    }

protected:
    struct Row {
        int key;
        int64_t id;
    };

    void put_tablet(const TabletMetadata& metadata) {
        CHECK_OK(_tablet_mgr->put_tablet_metadata(metadata));
        CHECK_OK(_tablet_mgr->create_schema_file(metadata.id(), metadata.schema()));
    }

    // An empty tablet that owns the keys [lower, upper), as a split leaves it.
    int64_t create_split_child(std::optional<int> lower, std::optional<int> upper) {
        TabletMetadata child(*_tablet_metadata);
        child.set_id(next_id());
        auto append_bound = [](auto* bound, int value) {
            DatumVariant variant(get_type_info(LogicalType::TYPE_INT), Datum(value));
            VariantTuple tuple;
            tuple.append(variant);
            tuple.to_proto(bound);
        };
        if (lower.has_value()) {
            append_bound(child.mutable_range()->mutable_lower_bound(), *lower);
            child.mutable_range()->set_lower_bound_included(true);
        }
        if (upper.has_value()) {
            append_bound(child.mutable_range()->mutable_upper_bound(), *upper);
            child.mutable_range()->set_upper_bound_included(false);
        }
        put_tablet(child);
        return child.id();
    }

    int64_t write_rows(int64_t tablet_id, const std::vector<Row>& rows) {
        auto c0 = Int32Column::create();
        auto c1 = Int64Column::create();
        auto c2 = Int64Column::create();
        for (const auto& row : rows) {
            c0->append(row.key);
            c1->append(row.id);
            c2->append(row.key);
        }
        std::vector<SlotDescriptor> slots;
        slots.emplace_back(0, "c0", TYPE_INT_DESC);
        slots.emplace_back(1, "c1", TYPE_BIGINT_DESC);
        slots.emplace_back(2, "c2", TYPE_BIGINT_DESC);
        std::vector<SlotDescriptor*> slot_pointers;
        for (auto& slot : slots) {
            slot_pointers.emplace_back(&slot);
        }
        Chunk chunk({std::move(c0), std::move(c1), std::move(c2)}, _slot_cid_map);
        std::vector<uint32_t> indexes(rows.size());
        std::iota(indexes.begin(), indexes.end(), 0);

        const int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&slot_pointers)
                                                   .build());
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        return txn_id;
    }

    // A load of |rows| that left out the AUTO_INCREMENT column, whose ids are the candidates. The candidates are staged
    // rather than allocated by the writer, so that a test can also set the 0 that a writer puts for a key it takes for
    // an existing one.
    int64_t write_candidates(int64_t tablet_id, const std::vector<Row>& rows) {
        const int64_t txn_id = write_rows(tablet_id, rows);
        ASSIGN_OR_ABORT(auto written, _tablet_mgr->get_txn_log(tablet_id, txn_id));
        auto log = std::make_shared<TxnLog>(*written);
        auto* op_write = log->mutable_op_write();
        CHECK_EQ(1, op_write->rowset().segment_metas_size());
        op_write->mutable_txn_meta()->set_auto_increment_partial_update_column_id(1);
        op_write->clear_rewrite_segments_meta();
        op_write->add_rewrite_segments_meta()->set_name(gen_segment_filename(txn_id));
        CHECK_OK(_tablet_mgr->put_txn_log(log));
        _tablet_mgr->prune_metacache();
        return txn_id;
    }

    void publish(const PublishTabletInfo& tablet_info, int64_t new_version, int64_t txn_id) {
        const auto txn_info = TEST_txn_info(txn_id, time(nullptr));
        ASSERT_OK(publish_version(_tablet_mgr.get(), tablet_info, new_version - 1, new_version,
                                  std::span<const TxnInfoPB>(&txn_info, 1), /*skip_write_tablet_metadata=*/false)
                          .status());
    }

    // key -> id
    std::map<int, int64_t> read_ids(int64_t tablet_id, int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkFactory::new_chunk(*_schema, 128);
        std::map<int, int64_t> ids;
        while (true) {
            chunk->reset();
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); i++) {
                auto row = chunk->get(i);
                EXPECT_TRUE(ids.emplace(row[0].get_int32(), row[1].get_int64()).second)
                        << "key " << row[0].get_int32() << " is read twice";
            }
        }
        return ids;
    }

    // Publishes a load of the keys [0, 8) to the two children of a split at key 4. The left child has the key 3 and the
    // right child has |right_key|, which the load contains only if it is below 8. |existing_candidate| is what the load
    // wrote for the keys that exist.
    void test_publish_to_children(int right_key, int64_t existing_candidate) {
        const int64_t left = create_split_child(std::nullopt, 4);
        const int64_t right = create_split_child(4, std::nullopt);
        publish(PublishTabletInfo(left), 2, write_rows(left, {{3, 1003}}));
        publish(PublishTabletInfo(right), 2, write_rows(right, {{right_key, 1000 + right_key}}));

        std::vector<Row> candidates;
        std::map<int, int64_t> left_ids{{3, 1003}};
        std::map<int, int64_t> right_ids{{right_key, 1000 + right_key}};
        for (int key = 0; key < 8; key++) {
            const bool exists = key == 3 || key == right_key;
            candidates.push_back({key, exists ? existing_candidate : 100 + key});
            // Does nothing for a key that exists: it keeps its id.
            (key < 4 ? left_ids : right_ids).emplace(key, 100 + key);
        }
        const int64_t parent = _tablet_metadata->id();
        const int64_t txn_id = write_candidates(parent, candidates);
        publish(PublishTabletInfo(PublishTabletInfo::SPLITTING_TABLET, parent, left, 2, 0), 3, txn_id);
        publish(PublishTabletInfo(PublishTabletInfo::SPLITTING_TABLET, parent, right, 2, 1), 3, txn_id);

        // Every new row has its own candidate, so no id is in both children, and the rows that existed keep theirs.
        EXPECT_EQ(left_ids, read_ids(left, 3));
        EXPECT_EQ(right_ids, read_ids(right, 3));
    }
};

TEST_F(LakeAutoIncrementCrossPublishTest, test_children_take_own_candidate_ids) {
    test_publish_to_children(/*right_key=*/6, /*existing_candidate=*/999);
}

// A writer that looks the keys up writes 0 for one that exists. Read for a new row, that 0 deletes the row.
TEST_F(LakeAutoIncrementCrossPublishTest, test_children_keep_new_rows_next_to_zero_candidates) {
    test_publish_to_children(/*right_key=*/6, /*existing_candidate=*/0);
}

// All rows of the right child are new, so it does not rewrite the segment, but it still deletes the rows whose candidate
// is 0. Its key 7 is at position 3 of the slice, where the file has the 0 of the key 3.
TEST_F(LakeAutoIncrementCrossPublishTest, test_child_with_only_new_rows_keeps_them_next_to_zero_candidates) {
    test_publish_to_children(/*right_key=*/8, /*existing_candidate=*/0);
}

} // namespace starrocks::lake
