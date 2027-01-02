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
#include <string>

#include "column/chunk.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/schema.h"
#include "column/vectorized_fwd.h"
#include "common/logging.h"
#include "gen_cpp/Types_types.h"
#include "storage/chunk_helper.h"
#include "storage/datum_variant.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/tablet_reshard.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/test_util.h"
#include "storage/lake/transactions.h"
#include "storage/rowset/segment_options.h"
#include "storage/storage_engine.h"
#include "storage/tablet_schema.h"
#include "storage/variant_tuple.h"
#include "testutil/assert.h"
#include "testutil/id_generator.h"
#include "testutil/sync_point.h"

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

        _slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
        _slots.emplace_back(1, "c1", TypeDescriptor{LogicalType::TYPE_INT});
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
        EXPECT_TRUE(_update_mgr->TEST_check_primary_index_cache_ref(_tablet_metadata->id(), 1));
        remove_test_dir_or_die();
    }

    Chunk generate_data(int chunk_size, bool partial) {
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
            v0[i] = i;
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
                EXPECT_TRUE(
                        check_fn(cols[0]->get(i).get_int32(), cols[1]->get(i).get_int64(), cols[2]->get(i).get_int64()))
                        << "c0=" << cols[0]->get(i).get_int32() << "c1=" << cols[1]->get(i).get_int64()
                        << "c2=" << cols[2]->get(i).get_int64();
            }
            chunk->reset();
        }
        return ret;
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
    EXPECT_TRUE(_update_mgr->update_state_mem_tracker()->consumption() == 0);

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

// Loads with an __op column that leave out the AUTO_INCREMENT column. The parameter is whether the load has c2: only then
// it goes through the load spill.
class LakeAutoIncrementWithDeletesTest : public LakeAutoIncrementPartialUpdateTest,
                                         public testing::WithParamInterface<bool> {
public:
    void SetUp() override {
        LakeAutoIncrementPartialUpdateTest::SetUp();
        recreate_schema(1);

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
        LakeAutoIncrementPartialUpdateTest::TearDown();
    }

protected:
    struct RowOp {
        int key;
        int64_t c2;
        TOpType::type op;
    };

    static bool has_c2() { return GetParam(); }

    static RowOp upsert(int key, int64_t c2) { return {key, c2, TOpType::UPSERT}; }

    // The id that load_every_column() gives to a key.
    static int64_t old_id(int key) { return 100 + key; }

    void load_every_column(const std::vector<RowOp>& rows) { load(true, true, {rows}); }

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

    static constexpr int64_t kFirstNewId = 1000;

    int64_t _version = 1;
    std::shared_ptr<AutoIncrementMeta> _ids;
    std::vector<SlotDescriptor> _slot_descs;
    std::vector<SlotDescriptor*> _slots;
};

// Nobody waits for a manual flush. When one fails, the rows of its memtable are gone, and the load has to fail later.
TEST_P(LakeAutoIncrementWithDeletesTest, test_failed_manual_flush) {
    ASSERT_NO_FATAL_FAILURE(load_every_column({upsert(0, 0), upsert(1, 1)}));
    auto delta_writer = open_writer(false, has_c2());
    ASSERT_OK(write(delta_writer.get(), false, has_c2(), {upsert(2, 12)}));
    ASSERT_OK(delta_writer->manual_flush());
    ASSERT_NE(nullptr, _ids);

    // Key 4 is new, so its row needs an id. No id is left, and there is no FE to ask for more.
    const int64_t max_id = _ids->max;
    _ids->max = _ids->min;
    ASSERT_OK(write(delta_writer.get(), false, has_c2(), {upsert(1, 11), upsert(4, 14)}));
    const auto flush_st = delta_writer->manual_flush();
    ASSERT_FALSE(flush_st.ok());

    // There are ids again, but the rows of keys 1 and 4 are gone.
    _ids->max = max_id;
    EXPECT_EQ(flush_st.to_string(false), write(delta_writer.get(), false, has_c2(), {upsert(3, 13)}).to_string(false));
    EXPECT_EQ(flush_st.to_string(false), delta_writer->finish_with_txnlog().status().to_string(false));
    delta_writer->close();
}

INSTANTIATE_TEST_SUITE_P(LakeAutoIncrementWithDeletesTest, LakeAutoIncrementWithDeletesTest, testing::Bool(),
                         [](const testing::TestParamInfo<bool>& info) {
                             return std::string(info.param ? "with_c2" : "without_c2");
                         });

// A load that leaves out the AUTO_INCREMENT column writes a candidate id for each of its rows, and publish picks: a new
// row takes its candidate, a row whose key exists keeps the id it has. When the load was written before a tablet split
// and is published after it, every child reads its own slice of the segment, so a row's position in the slice is not its
// position in the file the candidates are read from.
class LakeAutoIncrementCrossPublishTest : public LakeAutoIncrementPartialUpdateTest {
public:
    void SetUp() override {
        LakeAutoIncrementPartialUpdateTest::SetUp();
        recreate_schema(1);
        // Range distribution requires the order-preserving key encoding, which the in-memory index does not support.
        _tablet_metadata->set_enable_persistent_index(true);
        _tablet_metadata->set_persistent_index_type(PersistentIndexTypePB::CLOUD_NATIVE);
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
        TxnInfoPB txn_info;
        txn_info.set_txn_id(txn_id);
        txn_info.set_txn_type(TXN_NORMAL);
        txn_info.set_combined_txn_log(false);
        txn_info.set_commit_time(time(nullptr));
        txn_info.set_force_publish(false);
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
        auto chunk = ChunkHelper::new_chunk(*_schema, 128);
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
