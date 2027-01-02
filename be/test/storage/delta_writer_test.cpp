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

#include "storage/delta_writer.h"

#include <gtest/gtest.h>

#include <map>
#include <numeric>
#include <set>

#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/sync_point.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "common/object_pool.h"
#include "gen_cpp/Types_types.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/local_tablet_reader.h"
#include "storage/storage_engine.h"
#include "storage/tablet_manager.h"
#include "storage/tablet_reader.h"
#include "storage/tablet_reader_params.h"
#include "storage/tablet_updates.h"
#include "storage/txn_manager.h"
#include "testutil/exprs_test_helper.h"

namespace starrocks {

TEST(DeltaWriterTest, test_partial_update_sort_key_conflict_check) {
    {
        // case-1. Row mode
        std::vector<int32_t> referenced_column_ids = {0, 1, 2, 3, 4};
        std::vector<ColumnId> sort_key_idxes = {0, 1, 2};
        size_t num_key_columns = 3;
        ASSERT_FALSE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::ROW_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));

        referenced_column_ids = {0, 1, 2, 3, 4};
        sort_key_idxes = {2, 3};
        num_key_columns = 3;
        ASSERT_FALSE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::ROW_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));

        referenced_column_ids = {0, 1, 2, 4};
        sort_key_idxes = {2, 3};
        num_key_columns = 3;
        ASSERT_TRUE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::ROW_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));
    }
    {
        // case-2. Column update mode
        std::vector<int32_t> referenced_column_ids = {0, 1, 2, 3, 4};
        std::vector<ColumnId> sort_key_idxes = {0, 1, 2};
        size_t num_key_columns = 3;
        ASSERT_FALSE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::COLUMN_UPDATE_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));

        referenced_column_ids = {0, 1, 2, 3, 4};
        sort_key_idxes = {2, 3};
        num_key_columns = 3;
        ASSERT_TRUE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::COLUMN_UPDATE_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));

        referenced_column_ids = {0, 1, 2, 3, 4};
        sort_key_idxes = {1, 2};
        num_key_columns = 3;
        ASSERT_FALSE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::COLUMN_UPDATE_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));

        referenced_column_ids = {0, 1, 2, 4};
        sort_key_idxes = {2, 3};
        num_key_columns = 3;
        ASSERT_FALSE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::COLUMN_UPDATE_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));
    }

    {
        // case-3. Column update mode with upsert
        std::vector<int32_t> referenced_column_ids = {0, 1, 2, 3, 4};
        std::vector<ColumnId> sort_key_idxes = {0, 1, 2};
        size_t num_key_columns = 3;
        ASSERT_FALSE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::COLUMN_UPSERT_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));

        referenced_column_ids = {0, 1, 2, 3, 4};
        sort_key_idxes = {2, 3};
        num_key_columns = 3;
        ASSERT_TRUE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::COLUMN_UPSERT_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));

        referenced_column_ids = {0, 1, 2, 3, 4};
        sort_key_idxes = {1, 2};
        num_key_columns = 3;
        ASSERT_FALSE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::COLUMN_UPSERT_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));

        referenced_column_ids = {0, 1, 2, 4};
        sort_key_idxes = {2, 3};
        num_key_columns = 3;
        ASSERT_TRUE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::COLUMN_UPSERT_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));

        referenced_column_ids = {0, 1, 2, 3, 4};
        sort_key_idxes = {0, 1};
        num_key_columns = 3;
        ASSERT_FALSE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::COLUMN_UPSERT_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));
    }

    {
        // case-4. auto mode & unknow mode
        std::vector<int32_t> referenced_column_ids = {0, 1, 2, 3, 4};
        std::vector<ColumnId> sort_key_idxes = {0, 1, 2};
        size_t num_key_columns = 3;
        ASSERT_FALSE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::AUTO_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));
        ASSERT_FALSE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::UNKNOWN_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));

        referenced_column_ids = {0, 1, 2, 3, 4};
        sort_key_idxes = {2, 3};
        num_key_columns = 3;
        ASSERT_FALSE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::AUTO_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));
        ASSERT_FALSE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::UNKNOWN_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));

        referenced_column_ids = {0, 1, 2, 4};
        sort_key_idxes = {2, 3};
        num_key_columns = 3;
        ASSERT_TRUE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::AUTO_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));
        ASSERT_TRUE(DeltaWriter::is_partial_update_with_sort_key_conflict(
                PartialUpdateMode::UNKNOWN_MODE, referenced_column_ids, sort_key_idxes, num_key_columns));
    }
}

class DeltaWriterMergeConditionTest : public testing::Test {
public:
    void SetUp() override {
        TCreateTabletReq request;
        request.tablet_id = kTabletId;
        request.__set_version(1);
        request.__set_version_hash(0);
        request.tablet_schema.schema_hash = kSchemaHash;
        request.tablet_schema.short_key_column_count = 1;
        request.tablet_schema.keys_type = TKeysType::PRIMARY_KEYS;
        request.tablet_schema.storage_type = TStorageType::COLUMN;
        for (size_t i = 0; i < kColumnNames.size(); i++) {
            TColumn column;
            column.column_name = kColumnNames[i];
            column.__set_is_key(i == 0);
            column.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
            request.tablet_schema.columns.emplace_back(column);
        }
        auto st = StorageEngine::instance()->create_tablet(request);
        ASSERT_TRUE(st.ok()) << st;
        _tablet = StorageEngine::instance()->tablet_manager()->get_tablet(kTabletId, false);
        ASSERT_TRUE(_tablet != nullptr);
    }

    void TearDown() override {
        if (_tablet != nullptr) {
            (void)StorageEngine::instance()->tablet_manager()->drop_tablet(kTabletId);
            _tablet.reset();
        }
    }

protected:
    // Slots for the first `num_columns` columns of the tablet, in schema order.
    const std::vector<SlotDescriptor*>& create_slots(size_t num_columns) {
        TDescriptorTableBuilder table_builder;
        TTupleDescriptorBuilder tuple_builder;
        for (size_t i = 0; i < num_columns; i++) {
            TSlotDescriptorBuilder slot_builder;
            tuple_builder.add_slot(slot_builder.type(LogicalType::TYPE_BIGINT)
                                           .column_name(kColumnNames[i])
                                           .column_pos(static_cast<int>(i))
                                           .nullable(false)
                                           .build());
        }
        tuple_builder.build(&table_builder);
        DescriptorTbl* tbl = nullptr;
        CHECK(DescriptorTbl::create(&_runtime_state, &_pool, table_builder.desc_tbl(), &tbl, /*chunk_size=*/4096).ok());
        return tbl->get_tuple_descriptor(0)->slots();
    }

    StatusOr<std::unique_ptr<DeltaWriter>> open_writer(int64_t txn_id, const std::vector<SlotDescriptor*>& slots,
                                                       PartialUpdateMode mode, const std::string& merge_condition) {
        DeltaWriterOptions options{};
        options.tablet_id = kTabletId;
        options.schema_hash = kSchemaHash;
        options.txn_id = txn_id;
        options.partition_id = kPartitionId;
        options.slots = &slots;
        options.replica_state = ReplicaState::Primary;
        options.partial_update_mode = mode;
        options.merge_condition = merge_condition;
        return DeltaWriter::open(options, &_mem_tracker);
    }

    bool has_txn(int64_t txn_id) {
        return StorageEngine::instance()->txn_manager()->has_txn(kPartitionId, txn_id, kTabletId,
                                                                 _tablet->schema_hash(), _tablet->tablet_uid());
    }

    static constexpr int64_t kTabletId = 20321;
    static constexpr int32_t kSchemaHash = 20321;
    static constexpr int64_t kPartitionId = 20321;
    inline static const std::vector<std::string> kColumnNames = {"k", "v1", "v2"};

    TabletSharedPtr _tablet;
    MemTracker _mem_tracker;
    RuntimeState _runtime_state;
    ObjectPool _pool;
};

TEST_F(DeltaWriterMergeConditionTest, test_column_mode_rejects_merge_condition) {
    const auto& partial_slots = create_slots(2);
    const auto& all_slots = create_slots(3);

    // Applying a column-mode partial update never evaluates merge_condition, so the writer must refuse the
    // combination when it opens, and roll back the transaction it has already prepared.
    int64_t txn_id = 1;
    for (auto mode : {PartialUpdateMode::COLUMN_UPSERT_MODE, PartialUpdateMode::COLUMN_UPDATE_MODE}) {
        auto writer = open_writer(txn_id, partial_slots, mode, "v1");
        ASSERT_TRUE(writer.status().is_not_supported()) << writer.status();
        ASSERT_FALSE(has_txn(txn_id));
        txn_id++;
    }

    // Row mode evaluates merge_condition when it applies the update.
    auto row_mode = open_writer(txn_id++, partial_slots, PartialUpdateMode::ROW_MODE, "v1");
    ASSERT_TRUE(row_mode.ok()) << row_mode.status();
    // Column mode without merge_condition has no condition to drop.
    auto no_condition = open_writer(txn_id++, partial_slots, PartialUpdateMode::COLUMN_UPSERT_MODE, "");
    ASSERT_TRUE(no_condition.ok()) << no_condition.status();
    // A load that writes every column is a full upsert, which evaluates merge_condition.
    auto all_columns = open_writer(txn_id++, all_slots, PartialUpdateMode::COLUMN_UPSERT_MODE, "v1");
    ASSERT_TRUE(all_columns.ok()) << all_columns.status();
}

// Loads that leave out the AUTO_INCREMENT column. The sink puts 0 in it, and the writer gives an id to the rows that
// need one.
class DeltaWriterMissAutoIncrementTest : public testing::Test {
public:
    void SetUp() override {
        TCreateTabletReq request;
        request.tablet_id = _tablet_id;
        request.__set_version(1);
        request.__set_version_hash(0);
        request.__set_table_id(kTableId);
        request.tablet_schema.schema_hash = kSchemaHash;
        request.tablet_schema.short_key_column_count = 1;
        request.tablet_schema.keys_type = TKeysType::PRIMARY_KEYS;
        request.tablet_schema.storage_type = storage_type();
        for (const auto& name : kColumnNames) {
            TColumn column;
            column.column_name = name;
            column.__set_is_key(name == "k");
            column.__set_aggregation_type(name == "k" ? TAggregationType::NONE : TAggregationType::REPLACE);
            column.__set_is_auto_increment(name == "id");
            if (name == "v2") {
                column.__set_default_value(std::to_string(kDefaultV2));
            }
            column.__set_is_allow_null(is_char(name));
            column.__set_type_desc(is_char(name)
                                           ? ExprsTestHelper::create_scalar_type_desc(TPrimitiveType::CHAR, kCharLen)
                                           : ExprsTestHelper::BigIntTTypeDesc);
            request.tablet_schema.columns.emplace_back(column);
        }
        ASSERT_OK(StorageEngine::instance()->create_tablet(request));
        _tablet = StorageEngine::instance()->tablet_manager()->get_tablet(_tablet_id, false);
        ASSERT_TRUE(_tablet != nullptr);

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
        if (_tablet != nullptr) {
            (void)StorageEngine::instance()->tablet_manager()->drop_tablet(_tablet_id);
            _tablet.reset();
        }
    }

protected:
    enum class LeftOut { NOTHING, ID, ID_AND_V2, ID_AND_C, ALL_BUT_V1 };

    struct RowOp {
        int64_t key;
        int64_t v1;
        TOpType::type op;
    };

    struct Row {
        int64_t id;
        int64_t v1;
        std::string c;
        int64_t v2;
        std::string c2;
    };

    virtual TStorageType::type storage_type() const { return TStorageType::COLUMN; }

    static RowOp upsert(int64_t key, int64_t v1) { return {key, v1, TOpType::UPSERT}; }
    static RowOp erase(int64_t key) { return {key, 0, TOpType::DELETE}; }

    // What a load of every column writes to id and v2, and what a load that leaves out only the id writes to v2.
    // Key 9 has the id 0: a user can set it.
    static int64_t old_id(int64_t key) { return key == 9 ? 0 : 100 + key; }
    static int64_t old_v2(int64_t key) { return 200 + key; }
    static int64_t given_v2(int64_t key) { return 300 + key; }
    // A load that has c writes the digits of v1 to it, or NULL when v1 is 0. One that has c2 writes the digits of the key,
    // or NULL when the key is odd.
    static std::string expected_c(int64_t v1) { return v1 == 0 ? "NULL" : std::to_string(v1); }
    static std::string expected_c2(int64_t key) { return key % 2 == 1 ? "NULL" : std::to_string(key); }
    static std::string char_value(const Datum& datum) {
        return datum.is_null() ? "NULL" : datum.get_slice().to_string();
    }

    static bool is_char(const std::string& column) { return column == "c" || column == "c2"; }

    static bool load_has(const std::string& column, LeftOut left_out) {
        switch (left_out) {
        case LeftOut::ID_AND_V2:
            return column != "v2";
        case LeftOut::ID_AND_C:
            return column != "c";
        case LeftOut::ALL_BUT_V1:
            return column != "c" && column != "v2" && column != "c2";
        default:
            return true;
        }
    }

    std::unique_ptr<DeltaWriter> open_writer(LeftOut left_out) {
        _slot_descs.clear();
        for (const auto& name : kColumnNames) {
            if (load_has(name, left_out)) {
                _slot_descs.emplace_back(_slot_descs.size(), name,
                                         is_char(name) ? TypeDescriptor::create_char_type(kCharLen) : TYPE_BIGINT_DESC);
            }
        }
        _slot_descs.emplace_back(_slot_descs.size(), "__op", TYPE_TINYINT_DESC);
        _slots.clear();
        for (auto& slot : _slot_descs) {
            _slots.emplace_back(&slot);
        }

        DeltaWriterOptions options{};
        options.tablet_id = _tablet_id;
        options.schema_hash = kSchemaHash;
        options.txn_id = ++_txn_id;
        options.partition_id = kPartitionId;
        options.slots = &_slots;
        options.replica_state = ReplicaState::Primary;
        options.partial_update_mode = PartialUpdateMode::ROW_MODE;
        options.miss_auto_increment_column = left_out != LeftOut::NOTHING;
        auto writer = DeltaWriter::open(options, &_mem_tracker);
        CHECK_OK(writer.status());
        return std::move(writer).value();
    }

    Status write(DeltaWriter* writer, LeftOut left_out, const std::vector<RowOp>& rows) {
        auto k = Int64Column::create();
        auto id = Int64Column::create();
        auto v1 = Int64Column::create();
        auto c = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        auto v2 = Int64Column::create();
        auto c2 = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        auto op = Int8Column::create();
        auto append_char = [](Column* column, std::string value) {
            if (value == "NULL") {
                column->append_nulls(1);
            } else {
                // The sink pads a CHAR value with zero bytes.
                value.resize(kCharLen);
                column->append_datum(Datum(Slice(value)));
            }
        };
        for (const auto& row : rows) {
            append_char(c.get(), expected_c(row.v1));
            append_char(c2.get(), expected_c2(row.key));
            k->append(row.key);
            id->append(left_out == LeftOut::NOTHING ? old_id(row.key) : int64_t{0});
            v1->append(row.v1);
            v2->append(left_out == LeftOut::NOTHING ? old_v2(row.key) : given_v2(row.key));
            op->append(static_cast<int8_t>(row.op));
        }
        Columns columns;
        columns.emplace_back(std::move(k));
        columns.emplace_back(std::move(id));
        columns.emplace_back(std::move(v1));
        if (load_has("c", left_out)) {
            columns.emplace_back(std::move(c));
        }
        if (load_has("v2", left_out)) {
            columns.emplace_back(std::move(v2));
        }
        if (load_has("c2", left_out)) {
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
        return writer->write(chunk, indexes.data(), 0, indexes.size());
    }

    // Load `memtables`, each flushed on its own, as the next version of the tablet.
    void load(LeftOut left_out, const std::vector<std::vector<RowOp>>& memtables) {
        auto writer = open_writer(left_out);
        for (const auto& rows : memtables) {
            ASSERT_OK(write(writer.get(), left_out, rows));
            ASSERT_OK(writer->manual_flush());
        }
        ASSERT_OK(writer->close());
        ASSERT_OK(writer->commit());

        auto* txn_manager = StorageEngine::instance()->txn_manager();
        std::map<TabletInfo, std::pair<RowsetSharedPtr, bool>> rowsets;
        txn_manager->get_txn_related_tablets(_txn_id, kPartitionId, &rowsets);
        ASSERT_EQ(1, rowsets.size());
        const RowsetSharedPtr rowset = rowsets.begin()->second.first;
        ASSERT_OK(txn_manager->publish_txn(kPartitionId, _tablet, _txn_id, ++_version, rowset));
        // Wait for the apply: the writer of the next load looks up its keys in the primary index.
        std::vector<RowsetSharedPtr> applied_rowsets;
        ASSERT_OK(_tablet->updates()->get_applied_rowsets(_version, &applied_rowsets));
    }

    std::map<int64_t, Row> read_rows(bool all_loads_had_c = true) {
        std::map<int64_t, Row> rows;
        auto schema = ChunkHelper::convert_schema(_tablet->tablet_schema());
        TabletReader reader(_tablet, Version(0, _version), schema);
        CHECK_OK(reader.prepare());
        CHECK_OK(reader.open(TabletReaderParams()));
        auto chunk = ChunkFactory::new_chunk(schema, 1024);
        while (true) {
            chunk->reset();
            auto st = reader.get_next(chunk.get());
            if (st.is_end_of_file()) {
                return rows;
            }
            CHECK_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); i++) {
                auto row = chunk->get(i);
                const int64_t key = row[0].get_int64();
                const Row values{row[1].get_int64(), row[2].get_int64(), char_value(row[3]), row[4].get_int64(),
                                 char_value(row[5])};
                EXPECT_TRUE(rows.emplace(key, values).second) << "key " << key << " is visible twice";
                if (all_loads_had_c) {
                    EXPECT_EQ(expected_c(values.v1), values.c) << "key " << key;
                }
            }
        }
    }

    // How many ids the writers have taken.
    int64_t ids_taken() const { return _ids == nullptr ? 0 : _ids->min - kFirstNewId; }

    // One load deletes keys and writes them again in later memtables, some in the first segment and some behind it.
    void write_deleted_keys_again(LeftOut left_out) {
        ASSERT_NO_FATAL_FAILURE(load(LeftOut::NOTHING, {{upsert(0, 0), upsert(1, 1), upsert(2, 2), upsert(3, 3),
                                                         upsert(4, 4), upsert(5, 5), upsert(6, 6)}}));
        ASSERT_NO_FATAL_FAILURE(
                load(left_out, {// Only a delete file.
                                {erase(0), erase(1), erase(2), erase(3)},
                                // Segment 0. Key 7 is new.
                                {upsert(0, 10), upsert(2, 12), upsert(3, 13), upsert(4, 14), upsert(7, 17)},
                                // Segment 1 and a delete file.
                                {erase(2), erase(3), upsert(5, 15)},
                                // Segment 2.
                                {upsert(1, 21), upsert(2, 22)}}));
        auto rows = read_rows();

        // The last operation on a key wins, wherever it is in the load.
        std::map<int64_t, int64_t> v1;
        std::set<int64_t> ids;
        for (const auto& [key, row] : rows) {
            v1.emplace(key, row.v1);
            ids.emplace(row.id);
        }
        const std::map<int64_t, int64_t> expected_v1 = {{0, 10}, {1, 21}, {2, 22}, {4, 14}, {5, 15}, {6, 6}, {7, 17}};
        EXPECT_EQ(expected_v1, v1);
        EXPECT_EQ(rows.size(), ids.size()) << "two rows have the same id";
        // A key that the load deleted before it wrote the row is a new row with a new id, in the first segment too.
        for (int64_t key : {0, 1, 2, 7}) {
            EXPECT_GE(rows[key].id, kFirstNewId) << "key " << key;
        }
        // The rows of the other keys keep their id.
        for (int64_t key : {4, 5, 6}) {
            EXPECT_EQ(old_id(key), rows[key].id) << "key " << key;
        }
        // v2, but not of key 0: what it is in the first segment is not what this test is about.
        const bool has_v2 = left_out == LeftOut::ID;
        for (int64_t key : {1, 2, 7}) {
            EXPECT_EQ(has_v2 ? given_v2(key) : kDefaultV2, rows[key].v2) << "key " << key;
        }
        for (int64_t key : {4, 5}) {
            EXPECT_EQ(has_v2 ? given_v2(key) : old_v2(key), rows[key].v2) << "key " << key;
        }
        EXPECT_EQ(old_v2(6), rows[6].v2);
    }

    static constexpr int64_t kTableId = 20322;
    static constexpr int32_t kSchemaHash = 20322;
    static constexpr int64_t kPartitionId = 20322;
    static constexpr int64_t kFirstNewId = 1000;
    static constexpr int64_t kDefaultV2 = -1;
    static constexpr int kCharLen = 8;
    // All are BIGINT, but c and c2 are nullable CHAR columns.
    inline static const std::vector<std::string> kColumnNames = {"k", "id", "v1", "c", "v2", "c2"};

    // Another one for each test, and none that other tests use: a dropped tablet keeps its id for a while, and until then
    // no tablet can be created with it.
    const int64_t _tablet_id = kTableId * 1000000 + next_id();
    TabletSharedPtr _tablet;
    MemTracker _mem_tracker;
    std::shared_ptr<AutoIncrementMeta> _ids;
    std::vector<SlotDescriptor> _slot_descs;
    std::vector<SlotDescriptor*> _slots;
    int64_t _txn_id = 20322;
    int64_t _version = 1;
};

TEST_F(DeltaWriterMissAutoIncrementTest, test_write_deleted_keys_again) {
    write_deleted_keys_again(LeftOut::ID_AND_V2);
}

TEST_F(DeltaWriterMissAutoIncrementTest, test_write_deleted_keys_again_only_id_left_out) {
    write_deleted_keys_again(LeftOut::ID);
}

TEST_F(DeltaWriterMissAutoIncrementTest, test_load_without_deletes) {
    ASSERT_NO_FATAL_FAILURE(load(LeftOut::NOTHING, {{upsert(0, 0), upsert(1, 1), upsert(2, 2)}}));
    ASSERT_EQ(0, ids_taken());
    ASSERT_NO_FATAL_FAILURE(load(LeftOut::ID_AND_V2, {{upsert(0, 10), upsert(3, 13)}, {upsert(1, 11), upsert(4, 14)}}));
    // Only the two new keys take an id, whichever memtable they are in.
    EXPECT_EQ(2, ids_taken());
    auto rows = read_rows();
    ASSERT_EQ(5, rows.size());
    for (int64_t key : {0, 1, 2}) {
        EXPECT_EQ(old_id(key), rows[key].id);
        EXPECT_EQ(key < 2 ? 10 + key : key, rows[key].v1);
        EXPECT_EQ(old_v2(key), rows[key].v2);
    }
    for (int64_t key : {3, 4}) {
        EXPECT_EQ(kFirstNewId + key - 3, rows[key].id);
        EXPECT_EQ(10 + key, rows[key].v1);
        EXPECT_EQ(kDefaultV2, rows[key].v2);
    }
}

// Nobody waits for a manual flush. When one fails, the rows of its memtable are gone, and the load has to fail later.
TEST_F(DeltaWriterMissAutoIncrementTest, test_failed_manual_flush) {
    ASSERT_NO_FATAL_FAILURE(load(LeftOut::NOTHING, {{upsert(0, 0), upsert(1, 1)}}));
    auto writer = open_writer(LeftOut::ID_AND_V2);
    // Key 2 is new and takes an id.
    ASSERT_OK(write(writer.get(), LeftOut::ID_AND_V2, {erase(0), upsert(2, 12)}));
    ASSERT_OK(writer->manual_flush());
    ASSERT_EQ(1, ids_taken());

    // Behind the delete, the row of key 1 needs an id too. No id is left, and there is no FE to ask for more.
    const int64_t max_id = _ids->max;
    _ids->max = _ids->min;
    ASSERT_OK(write(writer.get(), LeftOut::ID_AND_V2, {upsert(1, 11)}));
    const auto flush_st = writer->manual_flush();
    ASSERT_FALSE(flush_st.ok());

    // There are ids again, but the row of key 1 is gone.
    _ids->max = max_id;
    EXPECT_EQ(flush_st.to_string(false), write(writer.get(), LeftOut::ID_AND_V2, {upsert(3, 13)}).to_string(false));
    EXPECT_EQ(flush_st.to_string(false), writer->close().to_string(false));
    EXPECT_EQ(flush_st.to_string(false), writer->commit().to_string(false));
}

// A row store table has one more column, which packs the values of each row. A point lookup of more than two columns
// reads it.
class DeltaWriterMissAutoIncrementRowStoreTest : public DeltaWriterMissAutoIncrementTest {
protected:
    TStorageType::type storage_type() const override { return TStorageType::COLUMN_WITH_ROW; }

    // One load updates rows before and behind a delete, and writes a new row.
    void look_up_updated_rows(LeftOut left_out) {
        ASSERT_NO_FATAL_FAILURE(load(LeftOut::NOTHING, {{upsert(1, 1), upsert(2, 2), upsert(3, 3), upsert(5, 5),
                                                         upsert(6, 0), upsert(9, 9)}}));
        ASSERT_NO_FATAL_FAILURE(
                load(left_out, {{erase(1), upsert(2, 12)},
                                {upsert(3, 13), upsert(4, 14), upsert(5, 0), upsert(6, 16), upsert(9, 19)}}));

        const bool has_c = load_has("c", left_out);
        auto rows = read_rows(has_c);
        ASSERT_EQ(6, rows.size());
        for (int64_t key : {2, 3, 5, 6, 9}) {
            EXPECT_EQ(old_id(key), rows[key].id) << "key " << key;
            EXPECT_EQ(key == 5 ? 0 : 10 + key, rows[key].v1) << "key " << key;
            EXPECT_EQ(load_has("v2", left_out) ? given_v2(key) : old_v2(key), rows[key].v2) << "key " << key;
            EXPECT_EQ(expected_c2(key), rows[key].c2) << "key " << key;
            if (!has_c) {
                EXPECT_EQ(expected_c(key == 6 ? 0 : key), rows[key].c) << "key " << key;
            }
        }

        // A point lookup of all values returns what the scan returns.
        auto keys = ChunkFactory::new_chunk(
                ChunkHelper::convert_schema(_tablet->tablet_schema(), std::vector<ColumnId>{0}), rows.size());
        auto values = ChunkFactory::new_chunk(
                ChunkHelper::convert_schema(_tablet->tablet_schema(), std::vector<ColumnId>{1, 2, 3, 4, 5}),
                rows.size());
        for (const auto& [key, row] : rows) {
            keys->get_column_raw_ptr_by_index(0)->append_datum(Datum(key));
        }
        LocalTabletReader reader;
        ASSERT_OK(reader.init(_tablet, _version));
        std::vector<bool> found;
        ASSERT_OK(reader.multi_get(*keys, std::vector<std::string>{"id", "v1", "c", "v2", "c2"}, found, *values));
        ASSERT_EQ(rows.size(), values->num_rows());
        size_t i = 0;
        for (const auto& [key, row] : rows) {
            const auto value = values->get(i++);
            EXPECT_EQ(row.id, value[0].get_int64()) << "key " << key;
            EXPECT_EQ(row.v1, value[1].get_int64()) << "key " << key;
            EXPECT_EQ(row.c, char_value(value[2])) << "key " << key;
            EXPECT_EQ(row.v2, value[3].get_int64()) << "key " << key;
            EXPECT_EQ(row.c2, char_value(value[4])) << "key " << key;
        }
    }
};

TEST_F(DeltaWriterMissAutoIncrementRowStoreTest, test_look_up_updated_rows) {
    look_up_updated_rows(LeftOut::ID_AND_V2);
}

TEST_F(DeltaWriterMissAutoIncrementRowStoreTest, test_look_up_updated_rows_only_id_left_out) {
    look_up_updated_rows(LeftOut::ID);
}

TEST_F(DeltaWriterMissAutoIncrementRowStoreTest, test_look_up_updated_rows_char_left_out) {
    look_up_updated_rows(LeftOut::ID_AND_C);
}

// More than two missing columns come from the packed rows, not from the columns.
TEST_F(DeltaWriterMissAutoIncrementRowStoreTest, test_look_up_updated_rows_all_but_v1_left_out) {
    look_up_updated_rows(LeftOut::ALL_BUT_V1);
}

} // namespace starrocks
